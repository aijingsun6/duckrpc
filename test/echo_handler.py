from typing import Any, Optional
import logging
from duckrpc.duck_handler import DuckHandler

from duckrpc.duck_socket import DuckSocket,DuckSocketCtx

LOGGER = logging.getLogger(__name__)


class EchoHandler(DuckHandler):
    def handle_socket_accept(self, sock: DuckSocket) -> None:
        LOGGER.info(f'handle_socket_accept, {sock}')

    def handle_msg(self, sock: DuckSocket, ctx:DuckSocketCtx,  data: Any) -> Optional[Any]:
        # LOGGER.info(f'handle {data} from {sock}, ctx={ctx}')
        return data

    def handle_socket_close(self, sock: DuckSocket) -> None:
        LOGGER.info(f'handler_socket_close, {sock}')

