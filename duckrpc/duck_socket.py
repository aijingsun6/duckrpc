import socket
import struct
import logging
import uuid
import json
from enum import Enum
from typing import Optional
from threading import RLock

HEADER_TYPE_RPC_CALL = 'RPC_CALL'
HEADER_TYPE_RPC_CALL_REPLY = 'RPC_CALL_REPLY'
HEADER_TYPE_RPC_CAST = 'RPC_CAST'

class DuckSocketCtx(object):
    h_type: str
    iid: str
    size: int

    def __str__(self) -> str:
        return f'iid = {self.iid}, h_type = {self.h_type}, len = {self.size}'

    def to_bytes(self) -> bytes:
        return json.dumps({
            'h_type': self.h_type,
            'iid': self.iid,
            'size': self.size
        }).encode('utf-8')

    def from_bytes(self, data: bytes, offset:int=None, limit:int=None):
        if offset is None:
            offset = 0
        if limit is None:
            limit = len(data)
        data:dict = json.loads(data[offset:offset+limit].decode('utf-8'))
        self.h_type = data.get('h_type')
        self.iid = data.get('iid')
        self.size = data.get('size')

class RecvStatus(Enum):
    CONTINUE = 'CONTINUE'
    COMPLETE = 'COMPLETE'
    SOCKET_CLOSED = 'SOCKET_CLOSED'

class RecvResult(object):
    status: RecvStatus
    ctx: Optional[DuckSocketCtx]
    data: Optional[bytes]

class DuckSocket(object):
    sock: socket.socket
    write_lock: RLock
    read_lock: RLock

    acc_bytes: bytes = b''
    body_size: int = 0
    header_size:int = 4

    logger: logging.Logger

    def __init__(self, sock: socket.socket, logger=None):
        self.sock = sock
        self.write_lock = RLock()
        self.read_lock = RLock()
        self.acc_bytes = b''
        self.header_size = 4
        self.body_size = 0
        if logger is None:
            self.logger = logging.getLogger(__name__)
        else:
            self.logger = logger

    def __str__(self):
        try:
            local = self.sock.getsockname()
        except Exception:
            local = ''
        try:
            peer = self.sock.getpeername()
        except Exception:
            peer = ''

        return f'{id(self.sock)},local={local},peer={peer}'

    def pack_size(self, size) -> bytes:
        if self.header_size == 4:
            return struct.pack('!I', size)
        elif self.header_size == 8:
            return struct.pack('!Q', size)
        else:
            raise RuntimeError(f'header_size error')

    def unpack_size(self, data: bytes, offset=0) -> int:
        if self.header_size == 4:
            return struct.unpack('!I', data[offset:offset+4])[0]
        elif self.header_size == 8:
            return struct.unpack('!Q', data[offset:offset+8])[0]
        else:
            raise RuntimeError(f'header_size error')

    def send(self, data: bytes, ctx: DuckSocketCtx=None) -> None:
        size = len(data)
        if ctx is None:
            ctx = DuckSocketCtx()
            ctx.iid =  str(uuid.uuid4())
            ctx.h_type = HEADER_TYPE_RPC_CALL
        ctx.size = size


        ctx_data = ctx.to_bytes()
        ctx_size = len(ctx_data)

        total_size = 4 + ctx_size + size # | 4 | header_data | body |

        with self.write_lock:
            self.sock.sendall(struct.pack('!I', total_size))
            self.sock.sendall(struct.pack('!I', ctx_size))
            self.sock.sendall(ctx_data)
            self.sock.sendall(data)
            self.logger.debug(f'send to {self},ctx = {ctx}')

    def recv(self) -> RecvResult:
        if self.body_size == 0:
            return self._recv_header()
        else:
            return self._recv_body()

    def _recv_header(self) -> RecvResult:
        with self.read_lock:
            head_size = 4
            data = self.sock.recv(head_size - len(self.acc_bytes))
            if len(data) == 0:
                res = RecvResult()
                res.status = RecvStatus.SOCKET_CLOSED
                return res
            self.acc_bytes += data
            if len(self.acc_bytes) == head_size:
                self.body_size = self.unpack_size(self.acc_bytes)
                self.acc_bytes = b''
            res = RecvResult()
            res.status = RecvStatus.CONTINUE
            return res

    def _recv_body(self) -> RecvResult:
        with self.read_lock:
            data = self.sock.recv(self.body_size - len(self.acc_bytes))
            self.logger.debug(f"{self} recv {len(data)} bytes")
            if len(data) == 0:
                res = RecvResult()
                res.status = RecvStatus.SOCKET_CLOSED
                return res
            self.acc_bytes += data
            if len(self.acc_bytes) == self.body_size:
                ctx_size = self.unpack_size(self.acc_bytes)
                ctx = DuckSocketCtx()
                ctx.from_bytes(self.acc_bytes, self.header_size, ctx_size)
                self.logger.debug(f'{self} recv body,{ctx}')
                data = self.acc_bytes[self.header_size+ctx_size:-1]
                self.body_size = 0
                self.acc_bytes = b''
                res = RecvResult()
                res.status = RecvStatus.COMPLETE
                res.ctx = ctx
                res.data = data
                return res
            res = RecvResult()
            res.status = RecvStatus.CONTINUE
            return res
