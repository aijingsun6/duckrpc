import os
from abc import ABC, abstractmethod
from typing import Generic, TypeVar
from .duck_socket import SOCKET_TYPE
import ipaddress
import socket

T = TypeVar("T")
IPV4 = 'ipv4'
IPV6 = 'ipv6'
class DuckFactory(ABC,Generic[T]):
    @abstractmethod
    def create(self) -> T:
        raise NotImplementedError()

    @abstractmethod
    def destroy(self, value: T) -> None:
        raise NotImplementedError()

def ip_type(ip_str:str) -> str:
    try:
        ip = ipaddress.ip_address(ip_str)
        if isinstance(ip, ipaddress.IPv6Address):
            return "ipv6"
        elif isinstance(ip, ipaddress.IPv4Address):
            return "ipv4"
    except ValueError:
        raise

class ClientSocketFactory(DuckFactory[SOCKET_TYPE]):
    host: str
    port: int

    def __init__(self,  host: str, port: int):
        self.host = host
        self.port = port

    def create(self) -> SOCKET_TYPE:
        if ip_type(self.host) == IPV4:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((self.host,self.port))
            return sock
        elif ip_type(self.host) == IPV6:
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            sock.connect((self.host, self.port))
            return sock

    def destroy(self, value: SOCKET_TYPE) -> None:
        pass

class ClientSocketUdsFactory(DuckFactory[SOCKET_TYPE]):
    sock_path: str

    def __init__(self, sock_path):
        self.sock_path = sock_path

    def create(self) -> SOCKET_TYPE:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(self.sock_path)
        return sock

    def destroy(self, value: SOCKET_TYPE) -> None:
        pass

class ServerSocketFactory(DuckFactory[SOCKET_TYPE]):
    host: str
    port: int

    def __init__(self,  host: str, port: int):
        self.host = host
        self.port = port

    def create(self) -> SOCKET_TYPE:
        if ip_type(self.host) == IPV4:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((self.host, self.port))
            return sock
        elif ip_type(self.host) == IPV6:
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            sock.bind((self.host, self.port))
            return sock

    def destroy(self, value: SOCKET_TYPE) -> None:
        pass

class ServerSocketUdsFactory(DuckFactory[SOCKET_TYPE]):
    sock_path: str

    def __init__(self,  sock_path: str):
        self.sock_path = sock_path

    def create(self) -> SOCKET_TYPE:
        if os.path.exists(self.sock_path):
            os.unlink(self.sock_path)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(self.sock_path)
        return sock

    def destroy(self, value: SOCKET_TYPE) -> None:
        if os.path.exists(self.sock_path):
            os.unlink(self.sock_path)
