from abc import ABC, abstractmethod
from typing import Generic, TypeVar
import logging
import socket

T = TypeVar("T")

class DuckFactory(ABC,Generic[T]):
    @abstractmethod
    def create(self) -> T:
        raise NotImplementedError()

    @abstractmethod
    def destroy(self, value: T) -> None:
        raise NotImplementedError()