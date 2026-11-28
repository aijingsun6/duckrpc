from dataclasses import dataclass

PACKET_TYPE_RPC_CALL = 'RPC_CALL'
PACKET_TYPE_RPC_CALL_REPLY = 'RPC_CALL_REPLY'
PACKET_TYPE_RPC_CAST = 'RPC_CAST'

@dataclass
class DuckPacket(object):
    iid: str
    p_type: str
    body: bytes

    def __init__(self, iid: str = None, p_type: str=None, body:bytes=None):
        self.iid = iid
        self.p_type = p_type
        self.body = body


       