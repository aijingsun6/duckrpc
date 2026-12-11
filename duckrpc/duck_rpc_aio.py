import selectors
import atexit
import logging
import os
import queue
import uuid
import traceback
from threading import Thread, Event, RLock
from concurrent.futures import ThreadPoolExecutor, Future
from typing import Callable, Optional, Any, Union

from .duck_coder import DuckCoder
from .duck_factory import DuckFactory, ClientSocketFactory, ClientSocketUdsFactory,ServerSocketFactory, ServerSocketUdsFactory
from .duck_rpc import RpcServer, RpcClient, RpcReply
from .duck_socket import DuckSocket, DuckSocketCtx, RecvResult, RecvStatus
from .duck_socket import  RPC_TYPE_CALL, RPC_TYPE_CAST, RPC_TYPE_CALL_REPLY, SOCKET_TYPE
from .duck_handler import DuckHandler
from .duck_pool import DuckPool, DuckPoolImpl

LOGGER: logging.Logger = logging.getLogger(__name__)
SEL = selectors.DefaultSelector()

RECV_WORKER_SIZE_DEFAULT = min(16, (os.cpu_count() or 1))
DISPATCH_WORKER_SIZE_DEFAULT = min(16, (os.cpu_count() or 1))


class SelectorKeyData(object):
    callback: Callable[[DuckSocket, int], Future]
    sock: DuckSocket
    def __init__(self,callback:Callable[[DuckSocket, int], Future], sock: DuckSocket):
        self.callback = callback
        self.sock = sock
    def __str__(self) -> str:
        return f'SelectorKeyData[callback={self.callback},sock:{self.sock}]'

class BaseRpcClient(RpcClient, DuckFactory[DuckSocket]):
    logger: logging.Logger
    name: str
    factory: DuckFactory[SOCKET_TYPE]
    coder: DuckCoder
    dispatch_worker_executor: ThreadPoolExecutor
    reply_dict: dict[str, queue.Queue[RpcReply]]
    pool: DuckPool[DuckSocket]

    def __init__(self,name:str,factory:DuckFactory[SOCKET_TYPE],coder: DuckCoder,
                 core_size=8,
                 max_size=16,
                 logger=None):
        if logger is not None:
            self.logger = logger
        else:
            self.logger = LOGGER
        self.name = name
        self.factory = factory
        self.coder = coder
        self.dispatch_worker_executor = ThreadPoolExecutor(max_workers=max_size,thread_name_prefix=f'{self.name}-dispatch')
        self.reply_dict = dict()
        self.pool = DuckPoolImpl(self.name, self, core_size=core_size, max_size=max_size, logger=self.logger)


    def call(self, body: Any, timeout: Union[int, float, None]) -> RpcReply:
        client: DuckSocket = self.pool.check_out(timeout=timeout)
        if client is None:
            raise queue.Empty
        ctx = DuckSocketCtx(rpc_type=RPC_TYPE_CALL, iid=str(uuid.uuid4()))
        data = self.coder.encode(body)
        q = queue.Queue()
        try:
            self.reply_dict[ctx.iid] = q
            client.send(data, ctx)
        except Exception:
            raise
        finally:
            self.pool.check_in(client)
        return q.get(timeout=timeout)

    def cast(self, body: Any, timeout: Union[int, float, None]) -> bool:
        client: DuckSocket = self.pool.check_out(timeout=timeout)
        if client is None:
            raise queue.Empty
        ctx = DuckSocketCtx(rpc_type=RPC_TYPE_CALL,iid = str(uuid.uuid4()))
        data = self.coder.encode(body)
        try:
            client.send(data, ctx)
        except Exception:
            raise
        finally:
            self.pool.check_in(client)
        return True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.pool.close()

    def close(self):
        self.pool.close()

    def read(self,sock:DuckSocket, mark: int) -> Future:
        return self.dispatch_worker_executor.submit(self.do_read, sock, mark)

    def do_read(self,sock:DuckSocket, mark: int):
        rr: RecvResult = sock.recv()
        LOGGER.debug(f'{self.name} do_read {rr}')
        reply = RpcReply()
        if rr.status == RecvStatus.SOCKET_CLOSED:
            self.pool.remove(sock)
        elif rr.status == RecvStatus.COMPLETE:
            ctx: DuckSocketCtx = rr.ctx
            iid= rr.ctx.iid
            q = self.reply_dict.get(iid)
            if q is not None:
                reply.success = ctx.success
                reply.error_msg = ctx.error_msg
                if reply.success:
                    reply.body = self.coder.decode(rr.data)
                q.put(reply)
            else:
                self.logger.warning(f'reply {iid},but queue is None')

    def create(self) -> DuckSocket:
        sock = self.factory.create()
        ret =  DuckSocket(sock,logger=self.logger)
        data: SelectorKeyData = SelectorKeyData(callback=self.read, sock=ret)
        SEL.register(sock, selectors.EVENT_READ, data)
        return ret

    def destroy(self, value: DuckSocket) -> None:
        sock = value.sock
        SEL.unregister(sock)
        self.factory.destroy(sock)

class BaseRpcServer(RpcServer):

    logger: logging.Logger
    name: str
    factory: DuckFactory[SOCKET_TYPE]
    coder: DuckCoder
    handler: DuckHandler
    svr_sock: DuckSocket
    backlog: int
    loop_flag: bool
    loop_event: Event
    active_sock: set[DuckSocket]
    main_executor: Optional[ThreadPoolExecutor]
    recv_worker_executor: ThreadPoolExecutor
    dispatch_worker_executor: ThreadPoolExecutor
    lock: RLock


    def __init__(self,name:str, factory: DuckFactory[SOCKET_TYPE], coder: DuckCoder, handler: DuckHandler,
                 backlog=1,
                 recv_worker_size=RECV_WORKER_SIZE_DEFAULT,
                 dispatch_worker_size=DISPATCH_WORKER_SIZE_DEFAULT,
                 logger=None):
        self.name = name
        if logger is not None:
            self.logger = logger
        else:
            self.logger = logging.getLogger(__name__)
        self.factory = factory
        self.coder = coder
        self.handler = handler
        self.backlog = backlog
        self.loop_flag = True
        self.loop_event = Event()
        self.active_sock = set()
        self.main_executor = None
        self.recv_worker_executor = ThreadPoolExecutor(max_workers=recv_worker_size,thread_name_prefix=f'{self.name}-recv')
        self.dispatch_worker_executor = ThreadPoolExecutor(max_workers=dispatch_worker_size,thread_name_prefix=f'{self.name}-dispatch')
        self.lock = RLock()

    def stop(self, wait=True):
        try:
            SEL.unregister(self.svr_sock.sock)
            # let factory destroy
            self.factory.destroy(self.svr_sock.sock)
        except Exception:
            pass
        for sock in list(self.active_sock):
            with self.lock:
                if sock in self.active_sock:
                    SEL.unregister(sock.sock)
                    sock.close()

        self.loop_flag = False
        self.loop_event.set()
        if self.main_executor:
            self.main_executor.shutdown(wait=wait)
        self.recv_worker_executor.shutdown(wait=wait)
        self.dispatch_worker_executor.shutdown(wait=wait)

    def accept(self, sock:DuckSocket, mark: int) -> Future:
        return self.recv_worker_executor.submit(self.do_accept, sock, mark)

    def do_accept(self,sock:DuckSocket, mark: int):
        conn, addr = sock.sock.accept()  # 应当已就绪
        self.logger.info(f'{self.name} accept conn, addr:{addr}')
        conn.setblocking(False)
        ds: DuckSocket = DuckSocket(sock=conn,logger=self.logger)
        data: SelectorKeyData = SelectorKeyData(callback=self.read, sock=ds)
        SEL.register(conn, selectors.EVENT_READ, data)
        self.active_sock.add(ds)
        self.dispatch_worker_executor.submit(self.do_handle_socket_accept, sock)

    def read(self,sock:DuckSocket, mark: int) -> Future:
        return self.recv_worker_executor.submit(self.do_read, sock, mark)

    def do_read(self,sock:DuckSocket, mark: int):
        rr: RecvResult = sock.recv()
        LOGGER.debug(f'{self.name} do_read {rr}')
        if rr.status == RecvStatus.SOCKET_CLOSED:
            with self.lock:
                if sock in self.active_sock:
                    SEL.unregister(sock.sock)
                    sock.close()
                    self.active_sock.remove(sock)
            self.dispatch_worker_executor.submit(self.do_handle_close, sock)
        elif rr.status == RecvStatus.COMPLETE:
            self.dispatch_worker_executor.submit(self.do_handle_data, sock, rr.ctx, rr.data)

    def do_handle_socket_accept(self,sock: DuckSocket):
        self.handler.handle_socket_accept(sock)

    def do_handle_close(self, sock: DuckSocket):
        self.handler.handle_socket_close(sock)

    def do_handle_data(self,  sock: DuckSocket, ctx: DuckSocketCtx, data: bytes):
        if ctx.rpc_type == RPC_TYPE_CAST:
            self.handler.handle_msg(sock, ctx,  self.coder.decode(data))
        elif ctx.rpc_type == RPC_TYPE_CALL:
            try:
                reply = self.handler.handle_msg(sock, ctx, self.coder.decode(data))
                if reply is not None:
                    reply_ctx = DuckSocketCtx(rpc_type=RPC_TYPE_CALL_REPLY,iid=ctx.iid,success=True)
                    sock.send(self.coder.encode(reply), reply_ctx)
            except Exception as error:
                reply_ctx = DuckSocketCtx(rpc_type=RPC_TYPE_CALL_REPLY,iid=ctx.iid,success=False,error_msg=str(error))
                sock.send(b'', reply_ctx)

    def start(self, block=True):
        self.logger.info(f'{self.name} start, block = {block}')
        self.loop_flag = True
        sock = self.factory.create()
        sock.setblocking(False)
        sock.listen(self.backlog)
        self.svr_sock = DuckSocket(sock, logger=self.logger)
        self.logger.info(f'svr_sock : {self.svr_sock}')
        data: SelectorKeyData = SelectorKeyData(callback=self.accept, sock = self.svr_sock)
        SEL.register(sock, selectors.EVENT_READ, data)
        if block:
            self.loop()
        else:
            self.main_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f'{self.name}-main')
            self.main_executor.submit(self.loop)

    def loop(self):
        while self.loop_flag:
            self.loop_event.wait()

class SelectorMain(object):
    loop: bool
    thread: Thread
    timeout: float

    def __init__(self):
        self.loop = True
        self.timeout = 2

    def run(self):
        LOGGER.info(f'run...')
        while self.loop:
            events = SEL.select()
            fu_dict: dict[DuckSocket,Future] = dict()
            for key, mask in events:
                data: SelectorKeyData = key.data
                LOGGER.debug(f'mask:{mask}, sock:{data.sock}')
                fu = data.callback(data.sock, mask)
                fu_dict[data.sock] = fu
            for ds, fu in fu_dict.items():
                try:
                    fu.result(timeout=self.timeout)
                except Exception as error:
                    LOGGER.info(f'{ds} callback fail with {error}')


    def start(self):
        self.thread = Thread(daemon=True,  name = 'duck_rpc_select_loop', target=self.run)
        self.thread.start()

    def stop(self):
        LOGGER.info(f'stop...')
        self.loop = False

class AIORpcClient(BaseRpcClient):
    def __init__(self,name:str,host: str, port:int, coder: DuckCoder,
                 core_size=8,
                 max_size=16,
                 logger=None):
        super().__init__(name,ClientSocketFactory(host,port), coder, core_size=core_size, max_size=max_size, logger=logger)

class AIOUdsRpcClient(BaseRpcClient):
    def __init__(self,name:str,sock_path:str, coder: DuckCoder,
                 core_size=8,
                 max_size=16,
                 logger=None):
        super().__init__(name,ClientSocketUdsFactory(sock_path), coder, core_size=core_size, max_size=max_size, logger=logger)

class AIORpcServer(BaseRpcServer):
    def __init__(self,name:str, host: str, port:int, coder: DuckCoder, handler: DuckHandler,
                 backlog=1,
                 recv_worker_size=RECV_WORKER_SIZE_DEFAULT,
                 dispatch_worker_size=DISPATCH_WORKER_SIZE_DEFAULT,
                 logger=None):
        super().__init__(name,
                         ServerSocketFactory(host,port),
                         coder,
                         handler,
                         backlog=backlog,
                         recv_worker_size=recv_worker_size,
                         dispatch_worker_size=dispatch_worker_size,
                         logger=logger)

class AIOUdsRpcServer(BaseRpcServer):
    def __init__(self,name:str, sock_path:str, coder: DuckCoder, handler: DuckHandler,
                 backlog=1,
                 recv_worker_size=RECV_WORKER_SIZE_DEFAULT,
                 dispatch_worker_size=DISPATCH_WORKER_SIZE_DEFAULT,
                 logger=None):
        super().__init__(name,
                         ServerSocketUdsFactory(sock_path),
                         coder,
                         handler,
                         backlog=backlog,
                         recv_worker_size=recv_worker_size,
                         dispatch_worker_size=dispatch_worker_size,
                         logger=logger)

__MAIN: SelectorMain = SelectorMain()
__MAIN.start()

atexit.register(__MAIN.stop)

