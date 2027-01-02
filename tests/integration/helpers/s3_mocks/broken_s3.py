import http.client
import http.server
import random
import socket
import socketserver
import string
import struct
import sys
import threading
import time
import urllib.parse

INF_COUNT = 100000000


def _and_then(value, func):
    assert callable(func)
    return None if value is None else func(value)


class MockControl:
    def __init__(self, cluster, container, port):
        self._cluster = cluster
        self._container = container
        self._port = port

    def _apply(self, url, timeout=10):
        # Retry while the flooded mock is briefly unreachable. Each attempt is short
        # and the total wait is capped, so a wedged mock that accepts the connection
        # but never replies fails within the window instead of stalling for minutes.
        response = ""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            response = self._cluster.exec_in_container(
                self._cluster.get_container_id(self._container),
                ["curl", "-s", "--connect-timeout", "1", "--max-time", "1", url],
                nothrow=True,
            )
            if response == "OK":
                return
            time.sleep(0.5)
        assert response == "OK", response

    def reset(self):
        self._apply(f"http://localhost:{self._port}/mock_settings/reset")

    def setup_action(
        self, when, count=None, after=None, action=None, action_args=None, key=None
    ):
        url = f"http://localhost:{self._port}/mock_settings/{when}?nothing=1"

        if count is not None:
            url += f"&count={count}"

        if after is not None:
            url += f"&after={after}"

        if action is not None:
            url += f"&action={action}"

        if action_args is not None:
            for x in action_args:
                url += f"&action_args={x}"

        # Only `at_object_get` reads it: the rule then applies to the requests for that object key.
        if key is not None:
            url += f"&key={urllib.parse.quote(key, safe='')}"

        self._apply(url)

    def setup_at_object_upload(self, **kwargs):
        self.setup_action("at_object_upload", **kwargs)

    def setup_at_part_upload(self, **kwargs):
        self.setup_action("at_part_upload", **kwargs)

    def setup_at_listing(self, **kwargs):
        self.setup_action("at_listing", **kwargs)

    def setup_at_object_delete(self, **kwargs):
        self.setup_action("at_object_delete", **kwargs)

    def setup_at_object_get(self, **kwargs):
        self.setup_action("at_object_get", **kwargs)

    def setup_at_create_multi_part_upload(self, **kwargs):
        self.setup_action("at_create_multi_part_upload", **kwargs)

    def setup_at_complete_multi_part_upload(self, **kwargs):
        self.setup_action("at_complete_multi_part_upload", **kwargs)

    def setup_at_abort_multi_part_upload(self, **kwargs):
        self.setup_action("at_abort_multi_part_upload", **kwargs)

    def setup_fake_puts(self, part_length):
        self._apply(
            f"http://localhost:{self._port}/mock_settings/fake_puts?when_length_bigger={part_length}"
        )

    def setup_fake_multpartuploads(self):
        self._apply(
            f"http://localhost:{self._port}/mock_settings/setup_fake_multpartuploads?"
        )

    def setup_delayed_marker_put(self, path_contains="tmp_"):
        encoded = urllib.parse.quote(path_contains, safe="")
        self._apply(
            f"http://localhost:{self._port}/mock_settings/delayed_marker_put?path_contains={encoded}"
        )

    def wait_delayed_marker_put(self, timeout=30):
        self._apply(
            f"http://localhost:{self._port}/mock_settings/wait_delayed_marker_put",
            timeout=timeout,
        )

    def release_delayed_marker_put(self):
        self._apply(
            f"http://localhost:{self._port}/mock_settings/release_delayed_marker_put"
        )

    def wait_delayed_marker_put_completed(self, timeout=30):
        self._apply(
            f"http://localhost:{self._port}/mock_settings/wait_delayed_marker_put_completed",
            timeout=timeout,
        )

    def setup_slow_answers(
        self, minimal_length=0, timeout=None, probability=None, count=None
    ):
        url = (
            f"http://localhost:{self._port}/"
            f"mock_settings/slow_put"
            f"?minimal_length={minimal_length}"
        )

        if timeout is not None:
            url += f"&timeout={timeout}"

        if probability is not None:
            url += f"&probability={probability}"

        if count is not None:
            url += f"&count={count}"

        self._apply(url)

    def setup_slow_get_answers(self, timeout=None, count=None):
        url = f"http://localhost:{self._port}/mock_settings/slow_get?nothing=1"

        if timeout is not None:
            url += f"&timeout={timeout}"

        if count is not None:
            url += f"&count={count}"

        response = self._cluster.exec_in_container(
            self._cluster.get_container_id(self._container),
            ["curl", "-s", url],
            nothrow=True,
        )
        assert response == "OK", response


class Throttler:
    def __init__(self, rate_limit_bps):
        self._lock = threading.Lock()
        self._rate_limit_bps = rate_limit_bps
        self._window_start = time.time()
        self._bytes_in_window = 0
        self._window_duration_seconds = 1.0

    @property
    def rate_limit_bps(self):
        with self._lock:
            return self._rate_limit_bps

    @rate_limit_bps.setter
    def rate_limit_bps(self, value):
        if value < 0:
            raise ValueError("rate_limit_bps must be non-negative")

        with self._lock:
            self._rate_limit_bps = value

    def check_and_update(self, size_bytes):
        with self._lock:
            now = time.time()
            if now - self._window_start >= self._window_duration_seconds:
                self._window_start = now
                self._bytes_in_window = 0

            self._bytes_in_window += size_bytes
            current_rate_bps = (
                self._bytes_in_window * 8
            ) / self._window_duration_seconds

            if current_rate_bps > self._rate_limit_bps:
                return False
            return True


class _ServerRuntime:
    throttler = Throttler(rate_limit_bps=int(10_000_000_000))

    class SlowPut:
        def __init__(
            self,
            lock,
            probability_=None,
            timeout_=None,
            minimal_length_=None,
            count_=None,
        ):
            self.lock = lock
            self.probability = probability_ if probability_ is not None else 1
            self.timeout = timeout_ if timeout_ is not None else 0.1
            self.minimal_length = minimal_length_ if minimal_length_ is not None else 0
            self.count = count_ if count_ is not None else INF_COUNT

        def __str__(self):
            return (
                f"probability:{self.probability}"
                f" timeout:{self.timeout}"
                f" minimal_length:{self.minimal_length}"
                f" count:{self.count}"
            )

        def get_timeout(self, content_length):
            with self.lock:
                if content_length > self.minimal_length:
                    if self.count > 0:
                        if (
                            _runtime.slow_put.probability == 1
                            or random.random() <= _runtime.slow_put.probability
                        ):
                            self.count -= 1
                            return _runtime.slow_put.timeout
            return None

    class SlowGet:
        def __init__(
            self,
            lock,
            timeout_=None,
            count_=None,
        ):
            self.lock = lock
            self.timeout = timeout_ if timeout_ is not None else 0.1
            self.count = count_ if count_ is not None else INF_COUNT

        def __str__(self):
            return f"timeout:{self.timeout} count:{self.count}"

        def get_timeout(self):
            with self.lock:
                if self.count > 0:
                    self.count -= 1
                    return self.timeout
            return None

    class ExpectedErrorAction:
        def inject_error(self, request_handler):
            data = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Error>"
                "<Code>ExpectedError</Code>"
                "<Message>mock s3 injected unretryable error</Message>"
                "<RequestId>txfbd566d03042474888193-00608d7537</RequestId>"
                "</Error>"
            )
            request_handler.write_error(400, data)

    class NoSuchUploadAction:
        # Answers directly instead of redirecting, so the upload is never completed upstream and
        # whatever object the key already holds stays in place.
        def __init__(self, early=None):
            # `1`: answer before reading the body, then reset the connection, like MinIO.
            # `lingering`: answer before reading the body, then read and drop a part of it before
            # the connection is reset, like AWS S3, which keeps reading for a while after its answer.
            self.early = early

        def inject_error(self, request_handler):
            data = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Error>"
                "<Code>NoSuchUpload</Code>"
                "<Message>The specified upload does not exist. The upload ID may be invalid, "
                "or the upload may have been aborted or completed.</Message>"
                "<RequestId>txfbd566d03042474888193-00608d7538</RequestId>"
                "</Error>"
            )
            if self.early in ("1", "lingering"):
                request_handler.send_response(404)
                request_handler.send_header("Content-Type", "text/xml")
                request_handler.send_header("Content-Length", str(len(data)))
                request_handler.send_header("Connection", "close")
                request_handler.end_headers()
                request_handler.wfile.write(bytes(data, "UTF-8"))
                request_handler.connection.shutdown(socket.SHUT_WR)
                if self.early == "lingering":
                    # like AWS S3: keep reading and dropping the body after the answer, but less than
                    # a large part, so that a client that does not watch the connection is still sending
                    connection = request_handler.connection
                    connection.settimeout(1)
                    to_drop = 8 * 1024 * 1024
                    while to_drop > 0:
                        try:
                            data = connection.recv(min(to_drop, 65536))
                        except OSError:
                            break
                        if not data:
                            break
                        to_drop -= len(data)
                # stop reading, wait, then close with the body unread, which resets the connection
                time.sleep(0.5)
                request_handler.connection.close()
            else:
                request_handler.write_error(404, data)

    class SlowDownAction:
        def __init__(self, code="SlowDown", status="429"):
            self.code = code
            self.status = int(status)

        def inject_error(self, request_handler):
            data = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Error>"
                f"<Code>{self.code}</Code>"
                "<Message>Slow Down.</Message>"
                "<RequestId>txfbd566d03042474888193-00608d7537</RequestId>"
                "</Error>"
            )
            request_handler.write_error(self.status, data)

    # make sure that Alibaba errors (QpsLimitExceeded, TotalQpsLimitExceededAction) are retriable
    # we patched contrib/aws to achive it: https://github.com/ClickHouse/aws-sdk-cpp/pull/22 https://github.com/ClickHouse/aws-sdk-cpp/pull/23
    # https://www.alibabacloud.com/help/en/oss/support/http-status-code-503
    class QpsLimitExceededAction:
        def inject_error(self, request_handler):
            data = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Error>"
                "<Code>QpsLimitExceeded</Code>"
                "<Message>Please reduce your request rate.</Message>"
                "<RequestId>txfbd566d03042474888193-00608d7537</RequestId>"
                "</Error>"
            )
            request_handler.write_error(429, data)

    class TotalQpsLimitExceededAction:
        def inject_error(self, request_handler):
            data = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<Error>"
                "<Code>TotalQpsLimitExceeded</Code>"
                "<Message>Please reduce your request rate.</Message>"
                "<RequestId>txfbd566d03042474888193-00608d7537</RequestId>"
                "</Error>"
            )
            request_handler.write_error(429, data)

    class ThrottleToBpsAction:
        def __init__(self, rate_limit_bps="10_000_000"):
            throttler = _runtime.throttler
            throttler.rate_limit_bps = int(rate_limit_bps)

        def inject_error(self, request_handler):
            throttler = _runtime.throttler
            headers = request_handler.headers
            content_length = int(headers.get("Content-Length", 0)) if headers else 0
            if throttler and not throttler.check_and_update(content_length):
                data = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    "<Error>"
                    "<Code>SlowDown</Code>"
                    "<Message>Slow Down.</Message>"
                    "<RequestId>txfbd566d03042474888193-00608d7537</RequestId>"
                    "</Error>"
                )
                request_handler.write_error(503, data)
            else:
                request_handler.redirect()

    class RedirectAction:
        def __init__(self, host="localhost", port=1):
            self.dst_host = _and_then(host, str)
            self.dst_port = _and_then(port, int)

        def inject_error(self, request_handler):
            request_handler.redirect(host=self.dst_host, port=self.dst_port)

    class ConnectionResetByPeerAction:
        def __init__(self, with_partial_data=None):
            self.partial_data = ""
            if with_partial_data is not None and with_partial_data == "1":
                self.partial_data = (
                    '<?xml version="1.0" encoding="UTF-8"?>\n'
                    "<InitiateMultipartUploadResult>\n"
                )

        def inject_error(self, request_handler):
            request_handler.read_all_input()

            if self.partial_data:
                request_handler.send_response(200)
                request_handler.send_header("Content-Type", "text/xml")
                request_handler.send_header("Content-Length", 10000)
                request_handler.end_headers()
                request_handler.wfile.write(bytes(self.partial_data, "UTF-8"))

            time.sleep(1)
            request_handler.close_connection = True
            request_handler.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            request_handler.connection.close()

    class BrokenPipeAction:
        def inject_error(self, request_handler):
            # partial read
            request_handler.rfile.read(50)

            time.sleep(1)
            request_handler.close_connection = True
            request_handler.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            request_handler.connection.close()

    class TimeoutAction:
        def inject_error(self, request_handler):
            request_handler.log_message("timeout action: read all input and send 200")

            request_handler.read_all_input()

            request_handler.send_response(200)
            request_handler.send_header("Content-Type", "text/xml")
            request_handler.end_headers()

            request_handler.log_message("timeout action: write partial data")
            request_handler.wfile.write(b'<?xml version="1.0" encoding="UTF-8"?> <')
            request_handler.wfile.flush()

            request_handler.log_message("timeout action: sleep")
            time.sleep(10)
            request_handler.log_message("timeout action: close connection")
            request_handler.close_connection = True
            request_handler.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            request_handler.connection.close()

    class ConnectionRefusedAction(RedirectAction):
        pass

    class DelayedMarkerPut:
        def __init__(self, path_contains):
            self.path_contains = path_contains
            self.arrived = threading.Event()
            self.release = threading.Event()
            self.completed = threading.Event()
            self.claim_lock = threading.Lock()
            self.claimed = False

        def try_claim(self, path):
            if self.path_contains not in urllib.parse.unquote(path):
                return False
            with self.claim_lock:
                if self.claimed:
                    return False
                self.claimed = True
                return True

        def forward_after_release(self, request_handler):
            content_length = int(request_handler.headers.get("Content-Length", 0))
            body = request_handler.rfile.read(content_length)
            self.arrived.set()
            if not self.release.wait(120):
                request_handler.send_response(500)
                request_handler.send_header("Content-Length", 0)
                request_handler.end_headers()
                return

            headers = dict(request_handler.headers.items())
            connection = http.client.HTTPConnection(
                request_handler.server.upstream_host,
                request_handler.server.upstream_port,
                timeout=30,
            )
            try:
                connection.request("PUT", request_handler.path, body=body, headers=headers)
                response = connection.getresponse()
                response_body = response.read()
                self.completed.set()
                request_handler.send_response(response.status)
                # The body is buffered and decoded, so send its own length, as `RequestHandler.forward` does:
                # without it the client waits for the end of the response until it times out.
                for name, value in response.getheaders():
                    if name.lower() not in (
                        "connection",
                        "transfer-encoding",
                        "content-length",
                    ):
                        request_handler.send_header(name, value)
                request_handler.send_header("Content-Length", len(response_body))
                request_handler.end_headers()
                if response_body:
                    request_handler.wfile.write(response_body)
            except (BrokenPipeError, ConnectionResetError):
                # The SDK request is expected to have timed out. The upstream PUT has still landed.
                pass
            finally:
                connection.close()

    class LostResponseAction:
        """Proxy mode only: the request reaches the upstream and takes effect there, but the client
        never sees the answer (the connection is reset instead), as with a network fault after the
        upstream has applied a PUT."""

        def inject_error(self, request_handler):
            server = request_handler.server
            request_handler.forward(server.upstream_host, server.upstream_port, relay_response=False)
            request_handler.close_connection = True
            request_handler.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            request_handler.connection.close()

    class CountAfter:
        def __init__(
            self, lock, count_=None, after_=None, action_=None, action_args_=[]
        ):
            self.lock = lock

            self.count = count_ if count_ is not None else INF_COUNT
            self.after = after_ if after_ is not None else 0
            self.action = action_
            self.action_args = action_args_

            if self.action == "connection_refused":
                self.error_handler = _ServerRuntime.ConnectionRefusedAction()
            elif self.action == "connection_reset_by_peer":
                self.error_handler = _ServerRuntime.ConnectionResetByPeerAction(
                    *self.action_args
                )
            elif self.action == "broken_pipe":
                self.error_handler = _ServerRuntime.BrokenPipeAction()
            elif self.action == "redirect_to":
                self.error_handler = _ServerRuntime.RedirectAction(*self.action_args)
            elif self.action == "slow_down":
                self.error_handler = _ServerRuntime.SlowDownAction(*self.action_args)
            elif self.action == "qps_limit_exceeded":
                self.error_handler = _ServerRuntime.QpsLimitExceededAction(
                    *self.action_args
                )
            elif self.action == "total_qps_limit_exceeded":
                self.error_handler = _ServerRuntime.TotalQpsLimitExceededAction(
                    *self.action_args
                )
            elif self.action == "throttle_to_bps":
                self.error_handler = _ServerRuntime.ThrottleToBpsAction(
                    *self.action_args
                )
            elif self.action == "timeout":
                self.error_handler = _ServerRuntime.TimeoutAction()
            elif self.action == "lost_response":
                self.error_handler = _ServerRuntime.LostResponseAction()
            elif self.action == "no_such_upload":
                self.error_handler = _ServerRuntime.NoSuchUploadAction(
                    *self.action_args
                )
            else:
                self.error_handler = _ServerRuntime.ExpectedErrorAction()

        @staticmethod
        def from_cgi_params(lock, params):
            return _ServerRuntime.CountAfter(
                lock=lock,
                count_=_and_then(params.get("count", [None])[0], int),
                after_=_and_then(params.get("after", [None])[0], int),
                action_=params.get("action", [None])[0],
                action_args_=params.get("action_args", []),
            )

        def __str__(self):
            return f"count:{self.count} after:{self.after} action:{self.action} action_args:{self.action_args}"

        def has_effect(self):
            with self.lock:
                if self.after:
                    self.after -= 1
                elif self.count:
                    self.count -= 1
                    return True
                return False

        def inject_error(self, request_handler):
            self.error_handler.inject_error(request_handler)

    def __init__(self):
        self.lock = threading.Lock()
        self.at_part_upload = None
        self.at_object_upload = None
        self.fake_put_when_length_bigger = None
        self.fake_uploads = dict()
        self.slow_put = None
        self.slow_get = None
        self.fake_multipart_upload = None
        self.at_create_multi_part_upload = None
        # Was only set by reset(): a listing before the first reset crashed the handler.
        self.at_listing = None
        self.delayed_marker_put = None
        self.at_object_get = None
        self.at_object_get_by_key = {}
        self.at_complete_multi_part_upload = None
        self.at_abort_multi_part_upload = None
        self.at_object_delete = None

    def register_fake_upload(self, upload_id, key):
        with self.lock:
            self.fake_uploads[upload_id] = key

    def is_fake_upload(self, upload_id, key):
        with self.lock:
            if upload_id in self.fake_uploads:
                return self.fake_uploads[upload_id] == key
        return False

    def reset(self):
        with self.lock:
            if self.delayed_marker_put is not None:
                self.delayed_marker_put.release.set()
            self.at_part_upload = None
            self.at_object_upload = None
            self.fake_put_when_length_bigger = None
            self.fake_uploads = dict()
            self.slow_put = None
            self.slow_get = None
            self.fake_multipart_upload = None
            self.at_create_multi_part_upload = None
            self.at_complete_multi_part_upload = None
            self.at_abort_multi_part_upload = None
            self.at_listing = None
            self.delayed_marker_put = None
            self.at_object_delete = None
            self.at_object_get = None
            self.at_object_get_by_key = {}


_runtime = _ServerRuntime()


def get_random_string(length):
    # choose from all lowercase letter
    letters = string.ascii_lowercase
    result_str = "".join(random.choice(letters) for i in range(length))
    return result_str


class RequestHandler(http.server.BaseHTTPRequestHandler):
    # Speak HTTP/1.1 with keep-alive, like real S3. With the default HTTP/1.0
    # every response closes the connection, so a client that works at full
    # speed opens a new connection per request and the resulting connection
    # storm causes sporadic connect timeouts and resets, which the tests
    # then observe as extra `S3WriteRequestsErrors` on top of the injected
    # ones. Keep-alive lets the client reuse connections and keeps the error
    # counters deterministic. Every response must carry `Content-Length`
    # (or close the connection deliberately, as the error actions do).
    protocol_version = "HTTP/1.1"

    throttler = _runtime.throttler

    def write_body(self, data):
        # A response to HEAD carries the headers of the equivalent GET, but never its body.
        # Writing one leaves unread bytes on a keep-alive connection, and the client then reads
        # them as the status line of the next response ("Invalid HTTP version string") or blocks
        # waiting for the rest of it.
        if self.command == "HEAD":
            return
        self.wfile.write(data)

    def _ok(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.write_body(b"OK")

    def _ping(self):
        self._ok()

    def read_all_input(self):
        content_length = int(self.headers.get("Content-Length", 0))
        to_read = content_length
        while to_read > 0:
            # read content in order to avoid error on client
            # Poco::Exception. Code: 1000, e.code() = 32, I/O error: Broken pipe
            # do it piece by piece in order to avoid big allocation
            size = min(to_read, 1024)
            str(self.rfile.read(size))
            to_read -= size

    def redirect(self, host=None, port=None):
        if host is None and port is None:
            host = self.server.upstream_host
            port = self.server.upstream_port
            if getattr(self.server, "proxy_mode", False):
                return self.forward(host, port)

        self.read_all_input()

        self.send_response(307)
        url = f"http://{host}:{port}{self.path}"
        self.log_message("redirect to %s", url)
        self.send_header("Location", url)
        self.send_header("Content-Length", "10")
        self.end_headers()
        self.write_body(b"Redirected")

    def forward(self, host, port, relay_response=True):
        """Proxy the request upstream instead of redirecting. The `Host` header is passed
        through unchanged so an AWS SigV4 signature computed for this mock stays valid: clients
        such as delta-kernel-rs follow a 307 without re-signing and would get 403 from the
        upstream. With `relay_response=False` the upstream answer is read and dropped."""
        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length) if content_length > 0 else b""
        headers = {
            k: v for k, v in self.headers.items() if k.lower() not in ("transfer-encoding", "connection")
        }
        conn = http.client.HTTPConnection(host, int(port), timeout=120)
        conn.request(self.command, self.path, body=body, headers=headers)
        upstream = conn.getresponse()
        data = b"" if self.command == "HEAD" else upstream.read()
        self.log_message("forward %s %s -> %s%s", self.command, self.path, upstream.status, "" if relay_response else " (response dropped)")
        if not relay_response:
            conn.close()
            return
        self.send_response(upstream.status)
        for k, v in upstream.getheaders():
            if k.lower() in ("transfer-encoding", "connection"):
                continue
            if k.lower() == "content-length" and self.command != "HEAD":
                continue
            self.send_header(k, v)
        if self.command != "HEAD":
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)
        conn.close()

    def write_error(self, http_code, data, content_length=None):
        if content_length is None:
            content_length = len(data)
        self.log_message("write_error %s", data)
        self.read_all_input()
        self.send_response(http_code)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", str(content_length))
        self.end_headers()
        if data:
            self.write_body(bytes(data, "UTF-8"))

    def _fake_put_ok(self):
        self.log_message("fake put")

        self.read_all_input()

        self.send_response(200)
        self.send_header("Content-Type", "text/xml")
        self.send_header("ETag", "b54357faf0632cce46e942fa68356b38")
        self.send_header("Content-Length", 0)
        self.end_headers()

    def _fake_uploads(self, path, upload_id):
        self.read_all_input()

        parts = [x for x in path.split("/") if x]
        bucket = parts[0]
        key = "/".join(parts[1:])
        data = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            "<InitiateMultipartUploadResult>\n"
            f"<Bucket>{bucket}</Bucket>"
            f"<Key>{key}</Key>"
            f"<UploadId>{upload_id}</UploadId>"
            "</InitiateMultipartUploadResult>"
        )

        self.send_response(200)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", len(data))
        self.end_headers()

        self.write_body(bytes(data, "UTF-8"))

    def _fake_post_ok(self, path):
        self.read_all_input()

        parts = [x for x in path.split("/") if x]
        bucket = parts[0]
        key = "/".join(parts[1:])
        location = "http://Example-Bucket.s3.Region.amazonaws.com/" + path
        data = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            "<CompleteMultipartUploadResult>\n"
            f"<Location>{location}</Location>\n"
            f"<Bucket>{bucket}</Bucket>\n"
            f"<Key>{key}</Key>\n"
            f'<ETag>"3858f62230ac3c915f300c664312c11f-9"</ETag>\n'
            f"</CompleteMultipartUploadResult>\n"
        )

        self.send_response(200)
        self.send_header("Content-Type", "text/xml")
        self.send_header("Content-Length", len(data))
        self.end_headers()

        self.write_body(bytes(data, "UTF-8"))

    def _mock_settings(self):
        parts = urllib.parse.urlsplit(self.path)
        path = [x for x in parts.path.split("/") if x]
        assert path[0] == "mock_settings", path
        if len(path) < 2:
            return self.write_error(400, "_mock_settings: wrong command")

        if path[1] == "at_part_upload":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_part_upload = _ServerRuntime.CountAfter.from_cgi_params(
                _runtime.lock, params
            )
            self.log_message("set at_part_upload %s", _runtime.at_part_upload)
            return self._ok()

        if path[1] == "at_object_upload":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_object_upload = _ServerRuntime.CountAfter.from_cgi_params(
                _runtime.lock, params
            )
            self.log_message("set at_object_upload %s", _runtime.at_object_upload)
            return self._ok()

        if path[1] == "delayed_marker_put":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            with _runtime.lock:
                current = _runtime.delayed_marker_put
                # `MockControl._apply` retries the setup after a lost answer. A PUT that already claimed
                # the current rule waits on it, so keep the rule until that PUT completes, otherwise the
                # release and the wait for completion would act on a replacement.
                if (
                    current is None
                    or not current.claimed
                    or current.completed.is_set()
                ):
                    _runtime.delayed_marker_put = _ServerRuntime.DelayedMarkerPut(
                        params.get("path_contains", ["tmp_"])[0]
                    )
            return self._ok()

        if path[1] == "wait_delayed_marker_put":
            delayed_put = _runtime.delayed_marker_put
            if delayed_put is None or not delayed_put.arrived.is_set():
                return self.write_error(425, "delayed marker PUT did not arrive")
            return self._ok()

        if path[1] == "release_delayed_marker_put":
            if _runtime.delayed_marker_put is None:
                return self.write_error(409, "delayed marker PUT is not configured")
            _runtime.delayed_marker_put.release.set()
            return self._ok()

        if path[1] == "wait_delayed_marker_put_completed":
            delayed_put = _runtime.delayed_marker_put
            if delayed_put is None or not delayed_put.completed.is_set():
                return self.write_error(425, "delayed marker PUT did not complete")
            return self._ok()

        if path[1] == "fake_puts":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.fake_put_when_length_bigger = int(
                params.get("when_length_bigger", [1024 * 1024])[0]
            )
            self.log_message("set fake_puts %s", _runtime.fake_put_when_length_bigger)
            return self._ok()

        if path[1] == "slow_put":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.slow_put = _ServerRuntime.SlowPut(
                lock=_runtime.lock,
                minimal_length_=_and_then(params.get("minimal_length", [None])[0], int),
                probability_=_and_then(params.get("probability", [None])[0], float),
                timeout_=_and_then(params.get("timeout", [None])[0], float),
                count_=_and_then(params.get("count", [None])[0], int),
            )
            self.log_message("set slow put %s", _runtime.slow_put)
            return self._ok()

        if path[1] == "slow_get":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.slow_get = _ServerRuntime.SlowGet(
                lock=_runtime.lock,
                timeout_=_and_then(params.get("timeout", [None])[0], float),
                count_=_and_then(params.get("count", [None])[0], int),
            )
            self.log_message("set slow get %s", _runtime.slow_get)
            return self._ok()

        if path[1] == "setup_fake_multpartuploads":
            _runtime.fake_multipart_upload = True
            self.log_message("set setup_fake_multpartuploads")
            return self._ok()

        if path[1] == "at_create_multi_part_upload":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_create_multi_part_upload = (
                _ServerRuntime.CountAfter.from_cgi_params(_runtime.lock, params)
            )
            self.log_message(
                "set at_create_multi_part_upload %s",
                _runtime.at_create_multi_part_upload,
            )
            return self._ok()

        if path[1] == "at_complete_multi_part_upload":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_complete_multi_part_upload = (
                _ServerRuntime.CountAfter.from_cgi_params(_runtime.lock, params)
            )
            self.log_message(
                "set at_complete_multi_part_upload %s",
                _runtime.at_complete_multi_part_upload,
            )
            return self._ok()

        if path[1] == "at_abort_multi_part_upload":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_abort_multi_part_upload = (
                _ServerRuntime.CountAfter.from_cgi_params(_runtime.lock, params)
            )
            self.log_message(
                "set at_abort_multi_part_upload %s",
                _runtime.at_abort_multi_part_upload,
            )
            return self._ok()

        if path[1] == "at_listing":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_listing = _ServerRuntime.CountAfter.from_cgi_params(
                _runtime.lock, params
            )
            self.log_message("set at_listing %s", _runtime.at_listing)
            return self._ok()

        if path[1] == "at_object_delete":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            _runtime.at_object_delete = _ServerRuntime.CountAfter.from_cgi_params(
                _runtime.lock, params
            )
            self.log_message("set at_object_delete %s", _runtime.at_object_delete)
            return self._ok()

        if path[1] == "at_object_get":
            params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
            rule = _ServerRuntime.CountAfter.from_cgi_params(_runtime.lock, params)
            key = params.get("key", [None])[0]
            if key is None:
                _runtime.at_object_get = rule
            else:
                _runtime.at_object_get_by_key[key] = rule
            self.log_message("set at_object_get %s for key %s", rule, key)
            return self._ok()

        if path[1] == "reset":
            _runtime.reset()
            self.log_message("reset")
            return self._ok()

        return self.write_error(400, "_mock_settings: wrong command")

    def do_GET(self):
        if self.path == "/":
            return self._ping()

        if self.path.startswith("/mock_settings"):
            return self._mock_settings()

        parts = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
        is_listing = params.get("list-type", [None])[0] is not None

        if is_listing and _runtime.at_listing is not None:
            if _runtime.at_listing.has_effect():
                return _runtime.at_listing.inject_error(self)

        if not is_listing:
            # `has_effect` takes `_runtime.lock` itself, so the lock must not be held here.
            for key, rule in list(_runtime.at_object_get_by_key.items()):
                if key in parts.path and rule.has_effect():
                    self.log_message("get at_object_get %s for key %s", rule, key)
                    return rule.inject_error(self)

        if not is_listing and _runtime.at_object_get is not None:
            if _runtime.at_object_get.has_effect():
                self.log_message("get at_object_get %s", _runtime.at_object_get)
                return _runtime.at_object_get.inject_error(self)

        if not is_listing and _runtime.slow_get is not None:
            timeout = _runtime.slow_get.get_timeout()
            if timeout is not None:
                self.log_message("slow get %s", timeout)
                time.sleep(timeout)

        self.log_message("get redirect")
        return self.redirect()

    def do_PUT(self):
        content_length = int(self.headers.get("Content-Length", 0))

        if _runtime.slow_put is not None:
            timeout = _runtime.slow_put.get_timeout(content_length)
            if timeout is not None:
                self.log_message("slow put %s", timeout)
                time.sleep(timeout)

        parts = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
        upload_id = params.get("uploadId", [None])[0]

        if upload_id is not None:
            if _runtime.at_part_upload is not None:
                self.log_message(
                    "put at_part_upload %s, %s, %s",
                    _runtime.at_part_upload,
                    upload_id,
                    parts,
                )

                if _runtime.at_part_upload.has_effect():
                    return _runtime.at_part_upload.inject_error(self)
            if _runtime.fake_multipart_upload:
                if _runtime.is_fake_upload(upload_id, parts.path):
                    return self._fake_put_ok()
        else:
            delayed_put = _runtime.delayed_marker_put
            if delayed_put is not None and delayed_put.try_claim(parts.path):
                self.log_message("holding first marker PUT %s", parts.path)
                return delayed_put.forward_after_release(self)
            if _runtime.at_object_upload is not None:
                if _runtime.at_object_upload.has_effect():
                    self.log_message(
                        "put error_at_object_upload %s, %s",
                        _runtime.at_object_upload,
                        parts,
                    )
                    return _runtime.at_object_upload.inject_error(self)
            if _runtime.fake_put_when_length_bigger is not None:
                if content_length > _runtime.fake_put_when_length_bigger:
                    self.log_message(
                        "put fake_put_when_length_bigger %s, %s, %s",
                        _runtime.fake_put_when_length_bigger,
                        content_length,
                        parts,
                    )
                    return self._fake_put_ok()

        self.log_message(
            "put redirect %s",
            parts,
        )
        return self.redirect()

    def do_POST(self):
        parts = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        # Multi-object delete is `POST /bucket?delete`.
        if "delete" in params and _runtime.at_object_delete is not None:
            if _runtime.at_object_delete.has_effect():
                return _runtime.at_object_delete.inject_error(self)

        uploads = params.get("uploads", [None])[0]
        if uploads is not None:
            if _runtime.at_create_multi_part_upload is not None:
                if _runtime.at_create_multi_part_upload.has_effect():
                    return _runtime.at_create_multi_part_upload.inject_error(self)

            if _runtime.fake_multipart_upload:
                upload_id = get_random_string(5)
                _runtime.register_fake_upload(upload_id, parts.path)
                return self._fake_uploads(parts.path, upload_id)

        upload_id = params.get("uploadId", [None])[0]
        if upload_id is not None:
            if _runtime.at_complete_multi_part_upload is not None:
                if _runtime.at_complete_multi_part_upload.has_effect():
                    return _runtime.at_complete_multi_part_upload.inject_error(self)

        if _runtime.is_fake_upload(upload_id, parts.path):
            return self._fake_post_ok(parts.path)

        return self.redirect()

    def do_HEAD(self):
        if _runtime.slow_get is not None:
            timeout = _runtime.slow_get.get_timeout()
            if timeout is not None:
                self.log_message("slow head %s", timeout)
                time.sleep(timeout)
        self.redirect()

    def do_DELETE(self):
        if _runtime.at_object_delete is not None:
            if _runtime.at_object_delete.has_effect():
                return _runtime.at_object_delete.inject_error(self)

        parts = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parts.query, keep_blank_values=False)
        upload_id = params.get("uploadId", [None])[0]
        if upload_id is not None and _runtime.at_abort_multi_part_upload is not None:
            if _runtime.at_abort_multi_part_upload.has_effect():
                self.log_message(
                    "delete at_abort_multi_part_upload %s, %s, %s",
                    _runtime.at_abort_multi_part_upload,
                    upload_id,
                    parts,
                )
                return _runtime.at_abort_multi_part_upload.inject_error(self)

        self.redirect()


class _ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    """Handle requests in a separate thread."""

    # With keep-alive a thread lives as long as its connection: do not let
    # idle connections block the server shutdown.
    daemon_threads = True

    # A client uploading many parts concurrently opens its connections all at
    # once; the default listen backlog of 5 drops the excess connection
    # attempts, and they surface as connect timeouts counted on top of the
    # injected errors.
    request_queue_size = 128

    def set_upstream(self, upstream_host, upstream_port, proxy_mode=False):
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.proxy_mode = proxy_mode


if __name__ == "__main__":
    httpd = _ThreadedHTTPServer(("0.0.0.0", int(sys.argv[1])), RequestHandler)
    if len(sys.argv) >= 4:
        # A 5th argument `proxy` forwards requests instead of answering with a 307 redirect.
        httpd.set_upstream(sys.argv[2], sys.argv[3], proxy_mode=(len(sys.argv) >= 5 and sys.argv[4] == "proxy"))
    else:
        httpd.set_upstream("minio1", 9001)
    httpd.serve_forever()
