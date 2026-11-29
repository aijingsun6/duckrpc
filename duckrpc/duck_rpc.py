from abc import ABC, abstractmethod
from typing import Any, Optional, Union

class RpcReply(object):
    success: bool
    body: Optional[Any]
    error_msg: Optional[str]

class RpcClient(ABC):

    @abstractmethod
    def call(self, body:Any, timeout:Union[int,float,None]) -> RpcReply:
        raise NotImplementedError()

    @abstractmethod
    def cast(self, body: Any, timeout:Union[int,float,None]) -> bool:
        raise NotImplementedError()

    @abstractmethod
    def __enter__(self):
        return self

    @abstractmethod
    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    @abstractmethod
    def close(self):
        pass

class RpcServer(ABC):

    @abstractmethod
    def start(self, block=True):
        raise NotImplementedError()

    @abstractmethod
    def stop(self, wait=True):
        raise NotImplementedError()


