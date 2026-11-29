import selectors
import atexit
import logging
import socket
import ssl
import os
from threading import Thread, Event
from concurrent.futures import ThreadPoolExecutor, Future


from typing import Any, Union, Callable

from .duck_factory import DuckFactory
from .duck_rpc import RpcClient, RpcServer, RpcReply
from .duck_socket import DuckSocket

LOGGER: logging.Logger = logging.getLogger(__name__)
SEL = selectors.DefaultSelector()
DISPATCH_THREAD_SIZE_DEFAULT = min(32, (os.cpu_count() or 1) + 4)
SOCKET_TYPE = Union[socket.socket, ssl.SSLSocket]

class SelectorKeyData(object):
    callback: Callable[[SOCKET_TYPE, int, Any], Future]
    raw_sock: SOCKET_TYPE
    ref: Any
    def __init__(self,callback:Callable[[SOCKET_TYPE, int, Any], Future],ref=None):
        self.callback = callback
        self.ref = ref

class AIORpcClient(RpcClient):
    def call(self, body: Any, timeout: Union[int, float, None]) -> RpcReply:
        pass

    def cast(self, body: Any, timeout: Union[int, float, None]) -> bool:
        pass

    def __enter__(self):
        pass

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def close(self):
        pass


class AIORpcServer(RpcServer):

    logger: logging.Logger
    name: str
    factory: DuckFactory
    svr_sock: SOCKET_TYPE
    backlog: int
    loop_flag = True
    loop_event: Event
    main_executor: ThreadPoolExecutor
    dispatch_worker_executor: ThreadPoolExecutor()

    def __init__(self,name:str, factory: DuckFactory,backlog=1, dispatch_worker_size=DISPATCH_THREAD_SIZE_DEFAULT, logger=None):
        self.name = name
        if logger is not None:
            self.logger = logger
        else:
            self.logger = logging.getLogger(__name__)
        self.factory = factory
        self.backlog = backlog
        self.loop_event = Event()
        self.main_executor = ThreadPoolExecutor(max_workers=1,thread_name_prefix=f'{self.name}-main')
        self.dispatch_worker_executor = ThreadPoolExecutor(max_workers=dispatch_worker_size,thread_name_prefix=f'{self.name}-dispatch')

    def stop(self, wait=True):
        pass

    def accept(self, sock:SOCKET_TYPE, mark: int, ref: Any) -> Future:
        return self.dispatch_worker_executor.submit(self.do_accept, sock, mark, ref)

    def do_accept(self,sock:SOCKET_TYPE, mark: int, ref: Any):
        conn, addr = sock.accept()  # 应当已就绪
        self.logger.info(f'accept {conn.getpeername()} from {addr}')
        conn.setblocking(False)
        ref: DuckSocket = DuckSocket(sock=conn,logger=self.logger)
        data: SelectorKeyData = SelectorKeyData(callback=self.read, ref=ref)
        SEL.register(sock,selectors.EVENT_READ, data)

    def read(self,sock:SOCKET_TYPE, mark: int, ref: Any) -> Future:
        return self.dispatch_worker_executor.submit(self.do_read, sock, mark, ref)

    def do_read(self,sock:SOCKET_TYPE, mark: int, ref: Any):
        pass

    def start(self, block=True):
        self.loop_flag = True
        self.svr_sock = self.factory.create()
        self.svr_sock.setblocking(False)
        self.svr_sock.listen(self.backlog)
        data: SelectorKeyData = SelectorKeyData(callback=self.accept, ref=None)
        SEL.register(self.svr_sock, selectors.EVENT_READ, data)

        if block:
            self.loop()
        else:
            self.main_executor.submit(self.loop)


    def loop(self):

        while self.loop_flag:
            self.loop_event.wait()




class SelectorMain(object):
    loop: bool
    thread: Thread

    def __init__(self):
        self.loop = True

    def run(self):
        while self.loop:
            events = SEL.select()
            acc: list[Future] = []
            for key, mask in events:
                data: SelectorKeyData = key.data
                fu = data.callback(data.raw_sock, mask, data.ref)
                acc.append(fu)
            

    def start(self):
        self.thread = Thread(daemon=True,  name = 'duck_rpc_aio_loop', target=self.run)
        self.thread.start()

    def stop(self):
        self.loop = False


__MAIN: SelectorMain = SelectorMain()
__MAIN.start()

atexit.register(__MAIN.stop)

