from abc import ABC ,abstractmethod
from typing import Optional, Any

from .duck_socket import DuckSocket, DuckSocketCtx

class DuckHandler(ABC):

    @abstractmethod
    def handler(self, sock: DuckSocket, ctx: DuckSocketCtx, data: Any) -> Optional[Any]:
        raise NotImplementedError()

    @abstractmethod
    def handler_socket_close(self, sock: DuckSocket) -> None:
        pass