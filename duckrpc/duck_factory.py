import os
from abc import ABC, abstractmethod
from typing import Generic, TypeVar
from .duck_socket import Socket
import ipaddress
import logging
import socket


T = TypeVar("T")
IPV4 = 'ipv4'
IPV6 = 'ipv6'

def get_logger(logger=None)-> logging.Logger:
    if logger is None:
        return logging.getLogger(__name__)
    else:
        return logger


class DuckFactory(ABC,Generic[T]):
    @abstractmethod
    def create(self) -> T:
        raise NotImplementedError()

    @abstractmethod
    def destroy(self, item: T) -> None:
        raise NotImplementedError()

def ip_type(ip_str:str) -> str:
    try:
        ip = ipaddress.ip_address(ip_str)
        if isinstance(ip, ipaddress.IPv6Address):
            return IPV6
        elif isinstance(ip, ipaddress.IPv4Address):
            return IPV4
    except ValueError:
        raise

class ClientSocketFactory(DuckFactory[Socket]):
    host: str
    port: int
    logger: logging.Logger

    def __init__(self,  host: str, port: int, logger=None):
        self.logger = get_logger(logger)
        self.host = host
        self.port = port

    def create(self) -> Socket:
        if ip_type(self.host) == IPV4:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((self.host,self.port))
        elif ip_type(self.host) == IPV6:
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            sock.connect((self.host, self.port))
        else:
            raise RuntimeError()
        res = Socket(sock=sock)
        self.logger.info(f'ClientSocketFactory create, {res}')
        return res

    def destroy(self, item: Socket) -> None:
        self.logger.info(f'ClientSocketFactory destroy socket {item}')
        item.close()

class ClientSocketUdsFactory(DuckFactory[Socket]):
    sock_path: str
    logger: logging.Logger

    def __init__(self, sock_path,logger=None):
        self.logger = get_logger(logger)
        self.sock_path = sock_path

    def create(self) -> Socket:

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(self.sock_path)
        res = Socket(sock=sock)
        self.logger.info(f'ClientSocketUdsFactory create {self.sock_path}, {res}')
        return res

    def destroy(self, item: Socket) -> None:
        self.logger.info(f'ClientSocketUdsFactory destroy {self.sock_path}, {item}')
        item.close()


class ServerSocketFactory(DuckFactory[Socket]):
    host: str
    port: int
    logger: logging.Logger
    def __init__(self,  host: str, port: int,logger=None):
        self.logger = get_logger(logger)
        self.host = host
        self.port = port

    def create(self) -> Socket:
        sock = None
        if ip_type(self.host) == IPV4:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((self.host, self.port))
        elif ip_type(self.host) == IPV6:
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            sock.bind((self.host, self.port))
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        res = Socket(sock=sock)
        self.logger.info(f'ServerSocketFactory create {res}')
        return res

    def destroy(self, item: Socket) -> None:
        self.logger.info(f'ServerSocketFactory destroy {item}')
        item.close()


class ServerSocketUdsFactory(DuckFactory[Socket]):
    sock_path: str
    logger: logging.Logger

    def __init__(self,  sock_path: str, logger=None):
        self.logger = get_logger(logger)
        self.sock_path = sock_path


    def create(self) -> Socket:
        if os.path.exists(self.sock_path):
            os.unlink(self.sock_path)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(self.sock_path)
        res = Socket(sock=sock)
        self.logger.info(f'ServerSocketUdsFactory create {self.sock_path}, {res}')
        return res

    def destroy(self, item: Socket) -> None:
        self.logger.info(f'ServerSocketUdsFactory destroy {item}')
        item.close()
        if os.path.exists(self.sock_path):
            os.unlink(self.sock_path)