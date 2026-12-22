"""Drive the public Waiting Room with each Locust user's HTTP session."""

import os
import re
import socket as sockets
from contextlib import contextmanager
from time import monotonic
from urllib.parse import parse_qs, unquote, urljoin, urlsplit

import socketio
from gevent import GreenletExit, Timeout
from gevent.event import Event
from requests import Request
from requests.cookies import get_cookie_header


WAITING_PAGE = '/waiting-room'
SOCKET_PATH = '/waiting-room/socket.io'
STATUS_PATH = '/waiting-room/status'
ASSETS = (f'{SOCKET_PATH}/socket.io.js', f'{WAITING_PAGE}/waiting.js')
REDIRECTS = {301, 302, 303, 307, 308}
TERMINAL_STATES = {'active', 'reserved', 'missing'}
WAITING_STATES = TERMINAL_STATES | {'queued'}
HTTP_TIMEOUT = 10


class WaitingRoomError(Exception):
    pass


class WaitingRoom:
    def __init__(self, client, host, request_event):
        try:
            origin = urlsplit(host)
        except ValueError as error:
            raise WaitingRoomError('LOCUST_HOST must be the public Bank HTTPS origin') from error
        if (origin.scheme != 'https' or not origin.hostname or origin.username is not None
                or origin.path not in ('', '/') or origin.query or origin.fragment):
            raise WaitingRoomError('LOCUST_HOST must be the public Bank HTTPS origin')
        self.client = client
        self.origin = f'https://{origin.netloc}'
        self.netloc = origin.netloc.lower()
        self.client.base_url = self.origin
        self.request_event = request_event
        self.admission_needed = False
        try:
            self.queue_timeout = int(os.environ.get('QUEUE_WAIT_TIMEOUT_SECONDS', '120'))
        except ValueError as error:
            raise WaitingRoomError('QUEUE_WAIT_TIMEOUT_SECONDS must be a positive integer') from error
        if self.queue_timeout <= 0:
            raise WaitingRoomError('QUEUE_WAIT_TIMEOUT_SECONDS must be a positive integer')

    def enter(self):
        with self.request('GET', '/') as response:
            if response.status_code != 200:
                raise WaitingRoomError('Initial Bank page was unavailable')

    @contextmanager
    def request(self, method, path, **kwargs):
        """Report normal Bank redirects while handling queue navigation separately."""
        if method != 'GET' and self.admission_needed:
            self.enter()
        path = self._location('/', path)
        history = []
        deadline = monotonic() + self.queue_timeout
        for _ in range(10):
            with self._request(method, path, **kwargs) as response:
                location = response.headers.get('Location')
                if response.status_code not in REDIRECTS or not location:
                    self.admission_needed = (response.status_code == 429 and
                                             response.headers.get('Retry-After') == '5')
                    response.history = history
                    yield response
                    return

                sent_path = response.request.path_url
                try:
                    next_path = self._location(sent_path, location)
                except WaitingRoomError as error:
                    response.failure(str(error))
                    raise
                if urlsplit(next_path).path.rstrip('/') == WAITING_PAGE:
                    if method != 'GET':
                        response.failure('Bank write was redirected to the Waiting Room')
                        self.admission_needed = True
                        response.history = history
                        yield response
                        return
                    self._wait(next_path, sent_path, deadline)
                    path = sent_path
                    continue

                if method != 'GET' and response.status_code in (307, 308):
                    response.failure('Bank redirect required resending a write')
                    response.history = history
                    yield response
                    return

                history.append(response)
                path, method, kwargs = next_path, 'GET', {}

        raise WaitingRoomError('Too many Bank or Waiting Room redirects')

    def _request(self, method, path, **kwargs):
        return self.client.request(method, path, name=urlsplit(path).path, timeout=HTTP_TIMEOUT,
                                   allow_redirects=False, catch_response=True, **kwargs)

    def _location(self, current_path, location):
        try:
            target = urlsplit(urljoin(self.origin + current_path, location))
        except ValueError as error:
            raise WaitingRoomError('Invalid Bank redirect') from error
        decoded_path = unquote(target.path)
        # The direct Bank frontend can build same-host redirects using its internal HTTP scheme.
        if (target.scheme not in ('https', 'http') or target.netloc.lower() != self.netloc
                or target.fragment
                or decoded_path.startswith('//')
                or re.search(r'[\\\x00-\x1f\x7f]', location + decoded_path)):
            raise WaitingRoomError('Invalid Bank redirect')
        return (target.path or '/') + (f'?{target.query}' if target.query else '')

    def _wait(self, page, original, deadline):
        started = monotonic()
        error = None
        try:
            query = parse_qs(urlsplit(page).query, keep_blank_values=True)
            if query.get('return') != [original]:
                raise WaitingRoomError('Waiting Room return path does not match the Bank request')

            remaining = max(0, deadline - monotonic())
            with Timeout(remaining, WaitingRoomError('Waiting Room admission timed out')):
                while True:
                    with self._request('GET', page) as response:
                        if response.status_code == 303:
                            if self._location(page, response.headers.get('Location', '')) != original:
                                response.failure('Invalid Waiting Room return redirect')
                                raise WaitingRoomError('Invalid Waiting Room return redirect')
                            return
                        if response.status_code != 200:
                            raise WaitingRoomError('Waiting Room page was unavailable')

                    for asset in ASSETS:
                        with self._request('GET', asset) as response:
                            if response.status_code != 200:
                                raise WaitingRoomError('Waiting Room script was unavailable')
                    # Reload the page, which validates the original URL before redirecting the browser.
                    if self._await_admission() == 'missing':
                        error = WaitingRoomError('Waiting Room ticket expired before admission')
        except GreenletExit:
            error = WaitingRoomError('Waiting Room user stopped before admission')
            raise
        except Exception as failure:
            error = failure
            raise
        finally:
            self.request_event.fire(request_type='WAIT', name='waiting-room admission',
                                    response_time=(monotonic() - started) * 1000,
                                    response_length=0, exception=error, context={})

    def _await_admission(self):
        # Requests computes the cookie header against this HTTPS host and path.
        handshake = Request('GET', self.origin + SOCKET_PATH).prepare()
        cookie = get_cookie_header(self.client.cookies, handshake)
        if not cookie or not re.search(r'(?:^|;\s*)wr_ticket=[A-Za-z0-9_-]{43}(?:;|$)', cookie):
            raise WaitingRoomError('Waiting Room response did not set a valid ticket')

        changed = Event()
        snapshot = {}

        def update(status):
            if not isinstance(status, dict) or status.get('state') not in WAITING_STATES:
                return
            previous = snapshot.get('version')
            version = status.get('version')
            if type(previous) is int and type(version) is int and version < previous:
                return
            if snapshot.get('state') not in TERMINAL_STATES:
                snapshot.update(status)
            changed.set()

        socket = socketio.Client(reconnection=False, request_timeout=5)
        socket.on('status', update)
        socket.on('progress', lambda _: None)
        socket.on('disconnect', lambda *_: changed.set())
        try:
            try:
                socket.connect(self.origin, headers={'Cookie': cookie}, transports=['websocket'],
                               socketio_path=SOCKET_PATH.strip('/'), wait_timeout=5)
            except socketio.exceptions.ConnectionError:
                pass

            delay = 0.5 if socket.connected else 1
            while snapshot.get('state') not in TERMINAL_STATES:
                # The browser suspends polling while receiving broadcast progress.
                broadcast = socket.connected and type(snapshot.get('sequence')) is int
                if changed.wait(timeout=None if broadcast else delay):
                    changed.clear()
                    delay = self._poll_delay(snapshot, socket.connected) if socket.connected else 0.75
                    continue

                with self._request('GET', STATUS_PATH, headers={'Cache-Control': 'no-store'}) as response:
                    try:
                        if response.status_code != 200:
                            delay = 3
                            continue
                        status = response.json()
                        if not isinstance(status, dict) or status.get('state') not in WAITING_STATES:
                            raise ValueError('Invalid Waiting Room status')
                        update(status)
                        delay = self._poll_delay(snapshot, socket.connected)
                    except ValueError:
                        response.failure('Invalid Waiting Room status')
                        delay = 3
                changed.clear()
            return snapshot['state']
        finally:
            if socket.connected:
                self._close(socket)

    @staticmethod
    def _close(socket):
        # Client.disconnect() closes the TLS socket while the read loop still uses it; under gevent that breaks
        # whichever connection reuses the file descriptor. End the read loop first, then close.
        websocket = socket.eio.ws
        try:
            websocket.sock.shutdown(sockets.SHUT_RDWR)
        except (AttributeError, OSError):
            pass  # Already closed by the server.
        socket.wait()
        websocket.shutdown()

    @staticmethod
    def _poll_delay(snapshot, connected):
        retry = snapshot.get('retryMs')
        delay = retry / 1000 if type(retry) is int and 0 < retry <= 12000 else 3
        return delay + 5 if connected else min(delay, 5)
