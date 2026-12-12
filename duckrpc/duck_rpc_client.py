import logging
import uuid
from typing import Optional, Any, Union
from .duck_rpc import RpcClient, RpcReply
from .duck_factory import DuckFactory,ClientSocketFactory,ClientSocketUdsFactory
from .duck_coder import Coder
from .duck_socket import Socket, RPC_TYPE_CALL, RPC_TYPE_CAST, RecvStatus, Session

class BaseOnceRpcClient(RpcClient):
    logger: logging.Logger
    name: str
    factory: DuckFactory[Socket]
    coder: Coder
    conn: Optional[Socket]
    close_flag: bool

    def __init__(self, name:str, factory: DuckFactory[Socket], coder: Coder, logger=None):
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
        ctx = Session(rpc_type=rpc_type, iid=str(uuid.uuid4()))
        data = self.coder.encode(body)
        self.conn.sock.settimeout(timeout)
        self.conn.send(data, ctx)
        return True

    def __enter__(self):
        self.conn = self.factory.create()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        if self.close_flag:
            return
        if self.conn:
            self.factory.destroy(self.conn)
        self.close_flag = True

class OnceRpcClient(BaseOnceRpcClient):
    def __init__(self, name: str, host:str, port:int, coder: Coder, logger=None):
        super().__init__(name,ClientSocketFactory(host,port),coder,logger)

class OnceUdsRpcClient(BaseOnceRpcClient):
    def __init__(self, name: str, sock_path:str, coder: Coder, logger=None):
        super().__init__(name,ClientSocketUdsFactory(sock_path),coder,logger)