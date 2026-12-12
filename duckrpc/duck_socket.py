import socket
import struct
import logging
import uuid
import json
from enum import Enum
from typing import Optional
from threading import RLock

RPC_TYPE_CALL = 'RPC_CALL'
RPC_TYPE_CALL_REPLY = 'RPC_CALL_REPLY'
RPC_TYPE_CAST = 'RPC_CAST'
PACK_SIZE = 4

def pack_header(value:int) -> bytes:
    if PACK_SIZE == 4:
        return struct.pack('!I', value)
    elif PACK_SIZE == 8:
        return struct.pack('!Q', value)
    else:
        raise RuntimeError(f'PACK_SIZE error {PACK_SIZE}')

def unpack_header(data: bytes, offset=0) -> int:
    if PACK_SIZE == 4:
        return struct.unpack('!I', data[offset:offset + 4])[0]
    elif PACK_SIZE == 8:
        return struct.unpack('!Q', data[offset:offset + 8])[0]
    else:
        raise RuntimeError(f'PACK_SIZE error {PACK_SIZE}')


def parse_data(data: bytes, offset=0) -> bytes:
    size = unpack_header(data, offset=offset)
    return data[offset + PACK_SIZE:offset + PACK_SIZE + size]

def check_rpc_type(value: str) -> bool:
    return value in [RPC_TYPE_CALL,RPC_TYPE_CALL_REPLY, RPC_TYPE_CAST]

class Session(object):
    rpc_type: Optional[str]
    iid: Optional[str]
    size: int
    success: bool
    msg: str
    def __init__(self, rpc_type:str=None,iid:str=None,size:int=0,success:bool=False,msg:str=''):
        self.rpc_type = rpc_type
        self.iid = iid
        self.size = size
        self.success = success
        self.msg = msg

    def __str__(self) -> str:
        return f'Session[iid={self.iid},rpc_type={self.rpc_type},size={self.size}]'

    def to_bytes(self) -> bytes:
        return json.dumps({
            'rpc_type': self.rpc_type,
            'iid': self.iid,
            'size': self.size,
            'success': self.success,
            'msg': self.msg
        }).encode('utf-8')

    def from_bytes(self, data: bytes, offset:int=None, limit:int=None):
        if offset is None:
            offset = 0
        if limit is None:
            limit = len(data)
        data:dict = json.loads(data[offset:offset+limit].decode('utf-8'))
        self.rpc_type = data.get('rpc_type')
        self.iid = data.get('iid')
        self.size = data.get('size')
        self.success = data.get('success')
        self.msg = data.get('msg')

class RecvStatus(Enum):
    CONTINUE = 'CONTINUE'
    COMPLETE = 'COMPLETE'
    SOCKET_CLOSED = 'SOCKET_CLOSED'

class RecvResult(object):
    status: RecvStatus
    session: Optional[Session]
    data: Optional[bytes]
    def __init__(self):
        self.status = RecvStatus.SOCKET_CLOSED
        self.session = None
        self.data = None
    def __str__(self) -> str:
        return f'RecvResult[status={self.status},session={self.session}]'

class Socket(object):
    sock: socket.socket
    write_lock: RLock
    read_lock: RLock

    acc_bytes: bytes = b''
    body_size: int = 0

    logger: logging.Logger

    def __init__(self, sock: socket.socket, logger=None):
        if logger is None:
            self.logger = logging.getLogger(__name__)
        else:
            self.logger = logger
        self.sock = sock
        self.write_lock = RLock()
        self.read_lock = RLock()
        self.acc_bytes = b''
        self.body_size = 0

    def __str__(self)->str:
        res: dict[str,str] = dict()
        res['id'] = f'{id(self.sock)}'
        res['timeout'] = f'{self.sock.gettimeout()}'
        res['blocking'] = f'{self.sock.getblocking()}'
        try:
            local = self.sock.getsockname()
            res['local'] = f'{local}'
        except Exception:
            pass
        try:
            peer = self.sock.getpeername()
            res['peer'] = f'{peer}'
        except Exception:
            pass
        acc = []
        for k,v in res.items():
            acc.append(f'{k}={v}')
        return 'Socket[' + ','.join(acc)+']'

    def send(self, data: bytes, ctx: Session=None) -> None:
        data_size = len(data)
        if ctx is None:
            raise RuntimeError(f'ctx is None')
        if not check_rpc_type(ctx.rpc_type):
            raise RuntimeError(f'rpc_type error {ctx.rpc_type}')
        if ctx.iid is None or len(ctx.iid) == 0:
            ctx.iid = str(uuid.uuid4())
        ctx.size = data_size

        ctx_data = ctx.to_bytes()
        ctx_size = len(ctx_data)

        total_size = PACK_SIZE + ctx_size + PACK_SIZE + data_size

        with self.write_lock:
            self.sock.sendall(pack_header(total_size))
            self.sock.sendall(pack_header(ctx_size))
            self.sock.sendall(ctx_data)
            self.sock.sendall(pack_header(data_size))
            self.sock.sendall(data)
            self.logger.debug(f'send to {self},ctx={ctx}')

    def recv(self) -> RecvResult:
        if self.body_size == 0:
            return self._recv_header()
        else:
            return self._recv_body()

    def _recv_header(self) -> RecvResult:
        with self.read_lock:
            data = self.sock.recv(PACK_SIZE - len(self.acc_bytes))
            if len(data) == 0:
                res = RecvResult()
                res.status = RecvStatus.SOCKET_CLOSED
                return res
            self.acc_bytes += data
            if len(self.acc_bytes) == PACK_SIZE:
                self.body_size = unpack_header(self.acc_bytes, offset=0)
                self.acc_bytes = b''
            res = RecvResult()
            res.status = RecvStatus.CONTINUE
            return res

    def _recv_body(self) -> RecvResult:
        with self.read_lock:
            data = self.sock.recv(self.body_size - len(self.acc_bytes))
            if len(data) == 0:
                res = RecvResult()
                res.status = RecvStatus.SOCKET_CLOSED
                return res
            self.acc_bytes += data
            if len(self.acc_bytes) == self.body_size:
                ctx_data = parse_data(self.acc_bytes, 0)
                session = Session()
                session.from_bytes(ctx_data)
                self.logger.debug(f'{self} recv body, session={session}')
                res = RecvResult()
                res.status = RecvStatus.COMPLETE
                res.session = session
                res.data = parse_data(self.acc_bytes, PACK_SIZE+len(ctx_data))
                self.body_size = 0
                self.acc_bytes = b''
                return res
            res = RecvResult()
            res.status = RecvStatus.CONTINUE
            return res

    def close(self):
        self.logger.info(f'close {self}')
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass