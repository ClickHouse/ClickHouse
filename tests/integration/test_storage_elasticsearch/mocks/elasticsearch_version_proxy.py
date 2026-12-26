import http.client
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM_HOST = "elasticsearch1"
UPSTREAM_PORT = 9200

state_lock = threading.Lock()
root_reply = None
sorts = []
authorization_requests = 0


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def reply(self, status, body, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_body(self):
        if self.headers.get("Transfer-Encoding", "").lower() != "chunked":
            return self.rfile.read(int(self.headers.get("Content-Length", 0)))

        body = b""
        while True:
            size = int(self.rfile.readline().split(b";", 1)[0], 16)
            if size == 0:
                while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                    pass
                return body
            body += self.rfile.read(size)
            self.rfile.readline()

    def handle_control(self, body):
        global root_reply, authorization_requests
        if self.path == "/_mock/root":
            with state_lock:
                root_reply = json.loads(body)
                sorts.clear()
            self.reply(200, b"{}")
        elif self.path == "/_mock/sorts":
            with state_lock:
                snapshot = list(sorts)
            self.reply(200, json.dumps(snapshot).encode())
        elif self.path == "/_mock/authorization_requests":
            # GET returns the number of proxied requests that carried `Authorization`, POST also resets it.
            with state_lock:
                count = authorization_requests
                if self.command == "POST":
                    authorization_requests = 0
            self.reply(200, str(count).encode())
        else:
            self.reply(404, b"{}")

    def handle_root(self):
        with state_lock:
            current = root_reply
        if current is None:
            self.reply(200, b"OK", "text/plain")
        elif "status" in current:
            self.reply(current["status"], b'{"error":"forbidden by the mock"}')
        else:
            self.reply(200, json.dumps({"version": {"number": current["version"]}}).encode())

    def forward(self, body):
        if self.path.startswith("/_search"):
            with state_lock:
                sorts.append(json.loads(body).get("sort"))

        headers = {
            name: value
            for name, value in self.headers.items()
            if name.lower() not in ("host", "content-length", "transfer-encoding", "connection")
        }
        connection = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT, timeout=60)
        try:
            connection.request(self.command, self.path, body=body or None, headers=headers)
            response = connection.getresponse()
            data = response.read()
            self.reply(response.status, data, response.getheader("Content-Type", "application/json"))
        finally:
            connection.close()

    def dispatch(self):
        global authorization_requests
        body = self.read_body()
        if self.path.startswith("/_mock/"):
            self.handle_control(body)
            return
        if "Authorization" in self.headers:
            with state_lock:
                authorization_requests += 1
        if self.command == "GET" and self.path == "/":
            self.handle_root()
        else:
            self.forward(body)

    do_GET = dispatch
    do_POST = dispatch
    do_PUT = dispatch
    do_DELETE = dispatch


ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
