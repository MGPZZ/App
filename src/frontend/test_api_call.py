"""Run with: python -m unittest test_api_call"""

import logging
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from api_call import ApiCall, ApiRequest


class SharedSessionTest(unittest.TestCase):
    """Backend calls share a connection but never share cookies"""

    def test_reuses_connection_without_keeping_cookies(self):
        """Two calls use one connection and the first reply's cookie is dropped"""
        peers, cookies = set(), []

        class Handler(BaseHTTPRequestHandler):
            """Replies with a cookie"""
            protocol_version = 'HTTP/1.1'

            def do_GET(self):  # pylint: disable=invalid-name
                """Records who called"""
                peers.add(self.client_address)
                cookies.append(self.headers.get('Cookie'))
                self.send_response(200)
                self.send_header('Set-Cookie', 'token=user-a')
                self.send_header('Content-Length', '0')
                self.end_headers()

            def log_message(self, *args):  # pylint: disable=arguments-differ
                """Stays quiet"""

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f'http://127.0.0.1:{server.server_port}/'
        for _ in range(2):
            call = ApiCall('test', ApiRequest(url, {}, 5), logging.getLogger())
            self.assertEqual(call.make_call().status_code, 200)
        server.shutdown()
        self.assertEqual(len(peers), 1)
        self.assertEqual(cookies, [None, None])
