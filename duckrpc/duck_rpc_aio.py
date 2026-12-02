import selectors
import atexit
import logging
import os
import uuid
from threading import Thread, Event
from concurrent.futures import ThreadPoolExecutor, Future
from typing import Any, Union, Callable, Optional
from .duck_coder import DuckCoder
from .duck_factory import DuckFactory, ClientSocketFactory, ClientSocketUdsFactory, ServerSocketFactory, ServerSocketUdsFactory
from .duck_rpc import RpcClient, RpcServer, RpcReply
from .duck_socket import DuckSocket, DuckSocketCtx, RecvResult, RecvStatus
from .duck_socket import  RPC_TYPE_CALL, RPC_TYPE_CAST, RPC_TYPE_CALL_REPLY, SOCKET_TYPE
from .duck_handler import DuckHandler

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

class BaseOnceRpcClient(RpcClient):
    logger: logging.Logger
    name: str
    factory: DuckFactory[SOCKET_TYPE]
    coder: DuckCoder
    conn: Optional[DuckSocket]
    close_flag: bool

    def __init__(self,name:str, factory: DuckFactory[SOCKET_TYPE], coder: DuckCoder,logger=None):
        if logger is None:
            self.logger = logging.getLogger(__name__)
        else:
            self.logger = logger
        self.name = name
        self.factory = factory
        self.coder = coder
        self.conn = None
        self.close_flag = False

    def call(self, body: Any, timeout: Union[int, float, None]) -> RpcReply:
        self.send(RPC_TYPE_CALL, body, timeout)
        result = RpcReply()
        while True:
            reply = self.conn.recv()
            if reply.status == RecvStatus.SOCKET_CLOSED:
                result.success = False
                result.error_msg = f'remote close'
                return result
            elif reply.status == RecvStatus.COMPLETE:
                result.success = True
                result.body = self.coder.decode(reply.data)
                return result

    def cast(self, body: Any, timeout: Union[int, float, None]) -> bool:
        return self.send(RPC_TYPE_CAST, body, timeout)

    def send(self, rpc_type:str, body: Any, timeout: Union[int, float, None]) -> bool:
        ctx = DuckSocketCtx()
        ctx.rpc_type = rpc_type
        ctx.iid = str(uuid.uuid4())
        data = self.coder.encode(body)
        self.conn.sock.settimeout(timeout)
        self.conn.send(data, ctx)
        return True

    def __enter__(self):
        sock = self.factory.create()
        self.conn = DuckSocket(sock=sock, logger=self.logger)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        if self.close_flag:
            return
        if self.conn:
            self.conn.close()
        self.close_flag = True

class AIOOnceRpcClient(BaseOnceRpcClient):
    def __init__(self, name: str, host:str,port:int, coder: DuckCoder, logger=None):
        super().__init__(name,ClientSocketFactory(host,port),coder,logger)

class AIOOnceUdsRpcClient(BaseOnceRpcClient):
    def __init__(self, name: str, sock_path:str, coder: DuckCoder, logger=None):
        super().__init__(name,ClientSocketUdsFactory(sock_path),coder,logger)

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

    def stop(self, wait=True):
        self.factory.destroy(self.svr_sock.sock)
        try:
            SEL.unregister(self.svr_sock.sock)
            self.svr_sock.close()
        except Exception:
            pass

        for sock in self.active_sock:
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

    def read(self,sock:DuckSocket, mark: int) -> Future:
        return self.recv_worker_executor.submit(self.do_read, sock, mark)

    def do_read(self,sock:DuckSocket, mark: int):
        rr: RecvResult = sock.recv()
        LOGGER.debug(f'{self.name} do_read {rr}')
        if rr.status == RecvStatus.SOCKET_CLOSED:
            self.dispatch_worker_executor.submit(self.do_handle_close, sock)
            SEL.unregister(sock.sock)
            sock.close()
            self.active_sock.remove(sock)
        elif rr.status == RecvStatus.COMPLETE:
            self.dispatch_worker_executor.submit(self.do_handle_data, sock, rr.ctx, rr.data)

    def do_handle_close(self, sock: DuckSocket):
        self.handler.handler_socket_close(sock)

    def do_handle_data(self,  sock: DuckSocket, ctx: DuckSocketCtx, data: bytes):
        if ctx.rpc_type == RPC_TYPE_CAST:
            self.handler.handler(sock, self.coder.decode(data))
        elif ctx.rpc_type == RPC_TYPE_CALL:
            reply = self.handler.handler(sock, self.coder.decode(data))
            if reply is not None:
                reply_ctx = DuckSocketCtx()
                reply_ctx.iid = ctx.iid
                reply_ctx.rpc_type = RPC_TYPE_CALL_REPLY
                sock.send(self.coder.encode(reply), reply_ctx)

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
            acc: list[Future] = []
            for key, mask in events:
                data: SelectorKeyData = key.data
                fu = data.callback(data.sock, mask)
                acc.append(fu)
            for fu in acc:
                try:
                    fu.result(timeout=self.timeout)
                except Exception as error:
                    LOGGER.info(f'callback fail with {error}')


    def start(self):
        self.thread = Thread(daemon=True,  name = 'duck_rpc_select_loop', target=self.run)
        self.thread.start()

    def stop(self):
        LOGGER.info(f'stop...')
        self.loop = False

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

