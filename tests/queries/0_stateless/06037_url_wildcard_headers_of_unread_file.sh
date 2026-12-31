#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs a local HTTP server serving index pages.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `url` with a listable glob in the path is read by the object storage over HTTP index pages, and
# a small file is read through a buffer that requests it in a background thread right after it is
# created. The `_headers` virtual column is the headers of the response to that request. A query
# that needs no data from the file (`RawBLOB` is one row whatever the data is) asked the buffer for
# the headers while the request was still in flight: a data race with the thread reading the
# response, and an empty `_headers` instead of the headers of the response.

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

# The response to the request for the data is delayed, so that the query gets to `_headers` first.
# Every response says in `X-Method` which request it answers: the metadata of the file is taken
# with `HEAD`, the data with `GET`. The server binds to the port 0 and reports the port the kernel
# gave it, so that it cannot collide with anything else running in parallel.
python3 -u -c "
import time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

PARTS = {'/data/part1.bin': b'hello\nworld\n'}
INDEX = b'<a href=\"part1.bin\">part1.bin</a>\n'

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def body(self):
        path = self.path.split('?')[0]
        if path == '/data/':
            return INDEX, 'text/html'
        return PARTS.get(path), 'application/octet-stream'

    def respond(self, with_body):
        data, content_type = self.body()
        if data is None:
            self.send_response(404)
            self.end_headers()
            if with_body:
                self.wfile.write(b'Not Found')
            return
        if with_body and content_type != 'text/html':
            time.sleep(0.5)
        # The part can be read with a range request, depending on the settings.
        rng = self.headers.get('Range')
        status = 200
        if rng:
            begin, end = rng.split('=')[1].split('-')
            begin = int(begin)
            end = min(int(end), len(data) - 1) if end else len(data) - 1
            content_range = 'bytes %d-%d/%d' % (begin, end, len(data))
            data = data[begin:end + 1]
            status = 206
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Accept-Ranges', 'bytes')
        if status == 206:
            self.send_header('Content-Range', content_range)
        self.send_header('Last-Modified', 'Thu, 01 Jan 2026 00:00:00 GMT')
        self.send_header('X-Method', 'GET' if with_body else 'HEAD')
        self.end_headers()
        if with_body:
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def do_HEAD(self):
        self.respond(False)

    def do_GET(self):
        self.respond(True)

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
HTTP_PID=$!
trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [[ -s "$PORT_FILE" ]] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")

GLOB_URL="http://127.0.0.1:${HTTP_PORT}/data/*.bin"

$CLICKHOUSE_CLIENT -q "
SET allow_experimental_url_wildcard_from_index_pages = 1;
SET http_max_tries = 1;
-- The file is requested in a background thread right after its read buffer is created.
SET remote_filesystem_read_method = 'threadpool';
SET remote_filesystem_read_prefetch = 1;
-- A query that reads only virtual columns asks the format only for the number of rows.
SET optimize_count_from_files = 1;

SELECT '-- only virtual columns, no data is needed for the number of rows';
SELECT _headers['X-Method'], _file
FROM url('${GLOB_URL}', RawBLOB, 's String');

SELECT '-- the same, with other virtual columns around _headers';
SELECT _file, _headers['X-Method'], _size
FROM url('${GLOB_URL}', RawBLOB, 's String');

SELECT '-- only virtual columns, the data is needed for the number of rows';
SELECT _headers['X-Method'], _file
FROM url('${GLOB_URL}', LineAsString, 's String');

SELECT '-- with the data';
SELECT _headers['X-Method'], _file, s
FROM url('${GLOB_URL}', RawBLOB, 's String');
"
