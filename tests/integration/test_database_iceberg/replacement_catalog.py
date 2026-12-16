"""Serve a different Iceberg table after the first `LoadTable` request."""

import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse


class Catalog(HTTPServer):
    def __init__(self, port, responses):
        super().__init__(("0.0.0.0", port), Handler)
        self.responses = responses
        self.loads = 0


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        uri = urlparse(self.path)
        path = uri.path
        if path == "/":
            payload = b"OK"
        elif path == "/v1/config":
            payload = json.dumps({"defaults": {}, "overrides": {}}).encode()
        elif path == "/v1/namespaces":
            namespaces = [] if parse_qs(uri.query).get("parent") else [["ns"]]
            payload = json.dumps({"namespaces": namespaces}).encode()
        elif path == "/v1/namespaces/ns/tables":
            payload = json.dumps({"identifiers": [{"namespace": ["ns"], "name": "replace"}]}).encode()
        elif path == "/v1/namespaces/ns/tables/replace":
            response = self.server.responses[min(self.server.loads, len(self.server.responses) - 1)]
            self.server.loads += 1
            payload = json.dumps(response).encode()
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    Catalog(int(sys.argv[1]), json.loads(sys.argv[2])).serve_forever()
