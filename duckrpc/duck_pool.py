import queue
from queue import Queue
from threading import RLock
import logging
import time
from abc import ABC, abstractmethod
from typing import Optional, Union,Generic,TypeVar
from .duck_factory import DuckFactory

T = TypeVar("T")
CORE_SIZE_DEFAULT = 8
MAX_SIZE_DEFAULT = 16

class DuckPool(ABC, Generic[T]):

    @abstractmethod
    def check_out(self, timeout: Union[None, int, float] = None) -> Optional[T]:
        raise NotImplementedError()

    @abstractmethod
    def check_in(self, item: T) -> None:
        raise NotImplementedError()

    @abstractmethod
    def remove(self, item: T) -> None:
        raise NotImplementedError()

    @abstractmethod
    def close(self):
        raise NotImplementedError()

class DuckPoolImpl(DuckPool[T]):
    name: str
    factory: DuckFactory[T]
    core_size: int
    max_size: int
    logger: logging.Logger

    lock: RLock
    all_items: set[any]
    idle_q: Queue[any]
    shutdown_flag: bool = False

    def __init__(self, name: str, factory: DuckFactory[T], core_size=CORE_SIZE_DEFAULT,max_size=MAX_SIZE_DEFAULT,logger=None):
        if logger is None:
            self.logger = logging.getLogger(__name__)
        else:
            self.logger = logger
        self.name = name
        self.factory = factory
        self.core_size = core_size
        self.max_size = max_size

        self.all_items = set()
        self.idle_q = Queue()
        self.lock = RLock()
        self.shutdown_flag = False
        self.build_core_items()

    def build_core_items(self):
        for _ in range(self.core_size):
            item = self.factory.create()
            if item is not None:
                self.all_items.add(item)
                self.idle_q.put(item)


    def check_in(self, item: T) -> None:
        if self.shutdown_flag:
            raise RuntimeError(f"pool {self.name} has shutdown.")
        logging.debug("check_in {}".format(item))
        with self.lock:
            if item in self.all_items:
                self.idle_q.put(item)
            else:
                self.logger.info(f"check_in {item} not valid.")

    def check_out(self, timeout: Union[None, int, float] = None) -> Optional[T]:
        if self.shutdown_flag:
            raise RuntimeError(f"pool {self.name} has shutdown.")

        if timeout is not None and not isinstance(timeout, (int, float)):
            raise ValueError("timeout must be one of None,int,float")
        timeout_at = None
        if timeout is not None:
            timeout_at = time.perf_counter() + timeout
        while True:
            self.logger.debug(f"check_out start with timeout_at = {timeout_at}")
            item = self.do_check_out(timeout_at=timeout_at)
            if item in self.all_items:
                return item
            else:
                self.logger.debug(f"{item} has removed.")

    def do_check_out(self, timeout_at: Union[None, int, float] = None):
        try:
            item = self.idle_q.get_nowait()
            if item is not None:
                return item
        except queue.Empty:
            pass

        with self.lock:
            if len(self.all_items) < self.max_size:
                item = self.factory.create()
                if item is not None:
                    self.all_items.add(item)
                    return item
        try:
            timeout = None
            if timeout_at is not None:
                timeout = timeout_at - time.perf_counter()
            return self.idle_q.get(timeout=timeout)
        except:
            raise


    def remove(self, item: T) -> None:
        with self.lock:
            if item not in self.all_items:
                return
            self.logger.info(f'remove {item}')
            self.all_items.remove(item)
            self.factory.destroy(item)

    def close(self):
        self.logger.info(f'shutdown {self.name}...')
        self.shutdown_flag = True
        for item in self.all_items:
            self.factory.destroy(item)
