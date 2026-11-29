from abc import ABC ,abstractmethod
from typing import Optional

from .duck_socket import DuckSocket, DuckSocketCtx

class DuckHandler(ABC):
    @abstractmethod
    def handler(self, sock: DuckSocket, ctc: DuckSocketCtx, value: any) -> Optional[any]:
        raise NotImplementedError()

    @abstractmethod
    def handler_socket_close(self, sock: DuckSocket) -> None:
        pass