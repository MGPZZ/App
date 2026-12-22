import unittest
from contextlib import nullcontext
from unittest.mock import Mock, patch

import socketio
from requests import Request
from requests.cookies import RequestsCookieJar

from waiting_room import WaitingRoom, WaitingRoomError


class WaitingRoomTests(unittest.TestCase):
    def setUp(self):
        self.origin = 'https://bank.example'
        self.cookies = RequestsCookieJar()
        self.cookies.set('wr_ticket', 'a' * 43, domain='bank.example', secure=True)
        self.client = Mock(cookies=self.cookies)
        self.event = Mock()
        self.room = WaitingRoom(self.client, self.origin, self.event)

    def response(self, path, code, location=None):
        request = Request('GET', self.origin + path).prepare()
        return Mock(status_code=code, request=request, headers={'Location': location} if location else {})

    def test_queued_get_fetches_assets_and_returns_to_exact_original_url(self):
        path = '/home?view=balance'
        page = '/waiting-room?return=%2Fhome%3Fview%3Dbalance'
        replies = [self.response(path, 303, page), self.response(page, 200),
                   self.response('/waiting-room/socket.io/socket.io.js', 200),
                   self.response('/waiting-room/waiting.js', 200), self.response(page, 303, path),
                   self.response(path, 200)]
        self.client.request.side_effect = [nullcontext(reply) for reply in replies]

        with patch.object(self.room, '_await_admission', return_value='reserved') as wait:
            with self.room.request('GET', path) as response:
                self.assertIs(response, replies[-1])
                self.assertEqual(response.history, [])
        self.assertEqual([call.args for call in self.client.request.call_args_list], [
            ('GET', path), ('GET', page), ('GET', '/waiting-room/socket.io/socket.io.js'),
            ('GET', '/waiting-room/waiting.js'), ('GET', page), ('GET', path)])
        wait.assert_called_once()
        self.assertIsNone(self.event.fire.call_args.kwargs['exception'])

    def test_rejects_an_unrelated_return_and_records_queue_failure(self):
        self.client.request.return_value = nullcontext(self.response(
            '/home', 303, '/waiting-room?return=%2Fother'))
        with self.assertRaises(WaitingRoomError):
            with self.room.request('GET', '/home'):
                self.fail('an invalid queue redirect must not be followed')
        self.client.request.assert_called_once()
        self.assertIsInstance(self.event.fire.call_args.kwargs['exception'], WaitingRoomError)

    def test_post_redirect_never_sends_second_post_and_retains_bank_history(self):
        post = self.response('/payment', 302, 'http://bank.example/home')
        self.client.request.side_effect = [nullcontext(post), nullcontext(self.response('/home', 200))]
        with self.room.request('POST', '/payment', data={'uuid': 'sample'}) as response:
            self.assertEqual(response.history, [post])
        self.assertEqual([call.args for call in self.client.request.call_args_list], [
            ('POST', '/payment'), ('GET', '/home')])
        self.assertNotIn('data', self.client.request.call_args.kwargs)

    def test_post_307_is_not_replayed(self):
        self.client.request.return_value = nullcontext(self.response('/payment', 307, '/home'))
        with self.room.request('POST', '/payment', data={'uuid': 'sample'}):
            pass
        self.client.request.assert_called_once()

    def test_expired_write_admission_visits_bank_before_next_independent_write(self):
        expired = self.response('/payment', 429)
        expired.headers['Retry-After'] = '5'
        replies = [expired, self.response('/', 200), self.response('/deposit', 200)]
        self.client.request.side_effect = [nullcontext(reply) for reply in replies]
        with self.room.request('POST', '/payment', data={'uuid': 'first'}):
            pass
        with self.room.request('POST', '/deposit', data={'uuid': 'later'}):
            pass
        self.assertEqual([call.args for call in self.client.request.call_args_list], [
            ('POST', '/payment'), ('GET', '/'), ('POST', '/deposit')])

    def test_socket_failure_falls_back_to_the_status_endpoint(self):
        ready = self.response('/waiting-room/status', 200)
        ready.json.return_value = {'state': 'active', 'version': 2}
        self.client.request.return_value = nullcontext(ready)
        websocket = Mock(connected=False)
        websocket.connect.side_effect = socketio.exceptions.ConnectionError('unavailable')
        with patch('waiting_room.socketio.Client', return_value=websocket):
            self.assertEqual(self.room._await_admission(), 'active')
        self.assertEqual(self.client.request.call_args.args, ('GET', '/waiting-room/status'))

    def test_configuration_rejects_nonpositive_timeout(self):
        with patch.dict('os.environ', {'QUEUE_WAIT_TIMEOUT_SECONDS': '0'}):
            with self.assertRaises(WaitingRoomError):
                WaitingRoom(self.client, self.origin, self.event)

    def test_socket_sends_the_https_cookie_and_disconnects_on_admission(self):
        handlers = {}
        websocket = Mock(connected=True)
        websocket.on.side_effect = lambda event, handler: handlers.update({event: handler})

        def connect(*args, **kwargs):
            handlers['progress'](10)
            handlers['status']({'state': 'reserved', 'version': 1})

        websocket.connect.side_effect = connect
        with patch('waiting_room.socketio.Client', return_value=websocket):
            self.assertEqual(self.room._await_admission(), 'reserved')
        self.assertEqual(websocket.connect.call_args.args, (self.origin,))
        self.assertEqual(websocket.connect.call_args.kwargs['headers']['Cookie'], 'wr_ticket=' + 'a' * 43)
        self.assertEqual(websocket.connect.call_args.kwargs['transports'], ['websocket'])
        self.assertEqual([name for name, *_ in websocket.mock_calls if name in (
            'eio.ws.sock.shutdown', 'wait', 'eio.ws.shutdown')], ['eio.ws.sock.shutdown', 'wait', 'eio.ws.shutdown'])
