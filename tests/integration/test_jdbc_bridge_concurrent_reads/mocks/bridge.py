import collections
import http.server
import sys
import threading
import urllib.parse

CONCURRENT_READS = 2
# Less than the default `http_receive_timeout` of 30 seconds, so the server does not retry a held request.
WAIT_TIMEOUT = 20

arrived = collections.Counter()
condition = threading.Condition()


# A mock of the JDBC bridge. It holds the `identifier_quote` requests of a data source
# until `CONCURRENT_READS` of them have arrived, and every table has the rows 1, 2, 3.
class RequestHandler(http.server.BaseHTTPRequestHandler):
    def _respond(self, body, code=200):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # Closing a connection with unread data would reset it, and the server would lose the response.
    def _read_body(self):
        if self.headers.get("Transfer-Encoding") == "chunked":
            while size := int(self.rfile.readline(), 16):
                self.rfile.read(size + 2)
            self.rfile.readline()
        else:
            self.rfile.read(int(self.headers.get("Content-Length", 0)))

    def do_GET(self):
        # "OK" is for `start_mock_servers`, "Ok." is for the handshake with the bridge.
        self._respond(b"Ok." if self.path.startswith("/ping") else b"OK")

    def do_POST(self):
        self._read_body()
        url = urllib.parse.urlparse(self.path)
        if url.path != "/identifier_quote":
            self._respond(b"\x01\x02\x03")
            return

        source = urllib.parse.parse_qs(url.query)["connection_string"][0]
        with condition:
            arrived[source] += 1
            condition.notify_all()
            all_arrived = condition.wait_for(
                lambda: arrived[source] >= CONCURRENT_READS, WAIT_TIMEOUT
            )

        if all_arrived:
            self._respond(b'\x01"')
        else:
            self._respond(b"The identifier_quote requests did not overlap", 400)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(
        ("0.0.0.0", int(sys.argv[1])), RequestHandler
    ).serve_forever()
