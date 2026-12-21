#!/usr/bin/env bash
# Tags: no-fasttest
# Needs a local HTTP server serving index pages.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `url` glob uses the web disk reader. Make the page cache fetch the two halves separately.
# The body and `ETag` alone do not tell us whether the server sent the requested half.
python3 - <<'PY'
import os
import shlex
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

data = b"1\n" * 32768 + b"2\n" * 32768

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        directory = self.path.endswith("/")
        body = b'<a href="data.csv">data.csv</a>\n' if directory else data
        header = self.headers.get("Range")
        if header and not directory and not (self.path.startswith("/ignore/") and header.startswith("bytes=0-")):
            begin, end = header.split("=")[1].split("-")
            begin, end = int(begin), int(end) if end else len(data) - 1
            if self.path.startswith("/offset/") and begin:
                begin, end = 0, end - begin
            size = len(data) + 1 if self.path.startswith("/size/") else len(data)
            body = data[begin:end + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {begin}-{end}/{size}")
        else:
            self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", "text/html" if directory else "text/csv")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("ETag", '"v1"')
        self.end_headers()
        if self.command == "GET":
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # The reader can reject the headers before receiving the body.

with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, tempfile.NamedTemporaryFile(dir=os.environ["CLICKHOUSE_TMP"], suffix=".yaml") as config:
    config.write(b"page_cache_max_size: 134217728\n")
    config.flush()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for mode in ("valid", "ignore", "offset", "size"):
        query = f"""
            SELECT sum(x) FROM url('http://127.0.0.1:{server.server_port}/{mode}/*.csv', CSV, 'x UInt64')
            SETTINGS allow_url_wildcard_from_index_pages=1, use_page_cache_for_object_storage=1, use_reader_executor=0,
                     page_cache_block_size=65536, page_cache_lookahead_blocks=1, http_max_tries=1
        """
        result = subprocess.run(shlex.split(os.environ["CLICKHOUSE_LOCAL"]) + ["--config-file", config.name, "-q", query],
                                capture_output=True, text=True)
        if mode in ("offset", "size"):
            assert result.returncode and "HTTP_RANGE_NOT_SATISFIABLE" in result.stderr, result
            print(mode, "rejected")
        else:
            assert not result.returncode, result.stderr
            print(mode, result.stdout.strip())
    server.shutdown()
PY
