from typing import Any, Optional
import logging
from duckrpc.duck_handler import Handler

from duckrpc.duck_socket import Socket,Session

LOGGER = logging.getLogger(__name__)


class EchoHandler(Handler):
    def handle_socket_accept(self, sock: Socket) -> None:
        LOGGER.info(f'handle_socket_accept, {sock}')

    def handle_msg(self, sock: Socket, session:Session, data: Any) -> Optional[Any]:
        # LOGGER.info(f'handle {data} from {sock}, session={session}')
        return data

    def handle_socket_close(self, sock: Socket) -> None:
        LOGGER.info(f'handler_socket_close, {sock}')

