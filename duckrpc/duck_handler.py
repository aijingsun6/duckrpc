from abc import ABC ,abstractmethod
from typing import Optional, Any

from .duck_socket import Socket, Session

class Handler(ABC):

    @abstractmethod
    def handle_socket_accept(self, sock: Socket) -> None:
        pass

    @abstractmethod
    def handle_msg(self, sock: Socket, session: Session, data: Any) -> Optional[Any]:
        raise NotImplementedError()

    @abstractmethod
    def handle_socket_close(self, sock: Socket) -> None:
        pass

