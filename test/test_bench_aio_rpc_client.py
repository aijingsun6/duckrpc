import unittest
import sys
import logging
import time
from concurrent.futures import ThreadPoolExecutor, Future

from duckrpc.duck_rpc_aio import AIORpcClient,AIORpcServer

from duckrpc.duck_coder import JsonCoder
import echo_handler

logging.basicConfig(stream=sys.stdout,
                    level=logging.INFO,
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
        cls.rpc_svr = AIORpcServer('echo-aio-rpc-server',HOST,PORT,JsonCoder(), echo_handler.EchoHandler())
        cls.rpc_svr.start(block=False)

    @classmethod
    def tearDownClass(cls):
        cls.rpc_svr.stop()

    def echo_thread(self,client:AIORpcClient,  times=10000):
        for _ in range(times):
            data = {'action': 'ping'}
            client.call(data, timeout=5)
    def test_bench(self):
        with AIORpcClient('client',HOST,PORT, JsonCoder(),core_size=16,max_size=16) as client:
            thread_num = 32
            rpc_call_per_thread = 100
            executor = ThreadPoolExecutor(max_workers=thread_num,thread_name_prefix='bench')
            acc: list[Future] = []
            start = time.perf_counter()
            for _ in range(thread_num):
                fu = executor.submit(self.echo_thread, client, rpc_call_per_thread)
                acc.append(fu)
            for fu in acc:
                fu.result()
            executor.shutdown(wait=True)
            cost = time.perf_counter()-start
            total_req = thread_num*rpc_call_per_thread
            qps = int(total_req * 1.0 / cost)
            LOGGER.info(f'send {total_req} rpc, {cost} s, qps = {qps}')

if __name__ == '__main__':
    unittest.main()