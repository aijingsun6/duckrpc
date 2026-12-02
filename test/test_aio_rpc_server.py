import unittest
import sys
import logging

from duckrpc.duck_rpc_aio import AIORpcServer
from duckrpc.duck_rpc_client import OnceRpcClient
from duckrpc.duck_coder import JsonCoder
import echo_handler

logging.basicConfig(stream=sys.stdout,
                    level=logging.DEBUG,
                    format="%(name)s [%(levelname)s] %(asctime)s %(threadName)s (%(filename)s %(lineno)d) - %(message)s")
LOGGER = logging.getLogger(__name__)

HOST = '127.0.0.1'
PORT = 8080

class TestAIORpcServer(unittest.TestCase):

    rpc_svr: AIORpcServer

    def test_upper(self):
        self.assertEqual('foo'.upper(), 'FOO')

    @classmethod
    def setUpClass(cls):
        cls.host = '127.0.0.1'
        cls.port = 8080
        cls.rpc_svr = AIORpcServer('echo',HOST,PORT,JsonCoder(), echo_handler.EchoHandler())
        cls.rpc_svr.start(block=False)

    @classmethod
    def tearDownClass(cls):
        cls.rpc_svr.stop()

    def test_echo(self):
        with OnceRpcClient('client',HOST, PORT,JsonCoder()) as client:
            data = {'action':'ping'}
            r = client.call(data,timeout=5)
            self.assertEqual(data, r.body)
            data = {'hello':'world'}
            r = client.call(data,timeout=5)
            self.assertEqual(data, r.body)




if __name__ == '__main__':
    unittest.main()