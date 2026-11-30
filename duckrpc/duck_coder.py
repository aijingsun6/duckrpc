from abc import ABC, abstractmethod
from typing import Any
import json

class DuckCoder(ABC):

    @abstractmethod
    def encode(self, body: Any) -> bytes:
        raise NotImplementedError()

    @abstractmethod
    def decode(self, data: bytes) -> Any:
        raise NotImplementedError()


class JsonCoder(DuckCoder):
    def encode(self, body: Any) -> bytes:
        return json.dumps(body).encode('utf-8')

    def decode(self, data: bytes) -> Any:
        return json.loads(data.decode('utf-8'))