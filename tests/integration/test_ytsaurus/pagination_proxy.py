import sys
from contextlib import closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer


class PaginationProxy(BaseHTTPRequestHandler):
    def reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            return self.reply(200, b"OK")
        if self.path.startswith("/api/v3/select_rows?"):
            if "fail_on_incomplete_result=true" not in self.path:
                return self.send_error(400, "Expected fail_on_incomplete_result=true")
        with closing(HTTPConnection(sys.argv[2], timeout=30)) as yt:
            yt.request("GET", self.path, headers=dict(self.headers))
            response = yt.getresponse()
            self.reply(response.status, response.read())

    def do_POST(self):
        # Read the entire request so ClickHouse finishes writing before we close the connection.
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            while size := int(self.rfile.readline(), 16):
                self.rfile.read(size + 2)
            self.rfile.readline()
        else:
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
        # Only the pages after the first send the `UInt64` cursor via POST.
        if self.path.startswith("/api/v3/select_rows?"):
            return self.reply(400, b"Injected second page failure")
        if not self.path.startswith("/api/v4/get_tablet_infos?"):
            return self.send_error(404)
        # Replay the tablet range captured before `trim_rows`.
        self.reply(200, b'{"tablets":[{"trimmed_row_count":0,"total_row_count":2}]}')


HTTPServer(("127.0.0.1", int(sys.argv[1])), PaginationProxy).serve_forever()
