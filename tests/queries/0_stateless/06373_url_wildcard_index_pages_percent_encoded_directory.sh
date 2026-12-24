#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs a local HTTP server serving index pages.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `url` with a listable glob in the path is read by the object storage over HTTP index pages. A
# relative link on the index page of a directory whose name is percent-encoded (`a%20b`) was resolved
# against the decoded directory path (`a b`), and then did not match the encoded path of the listed
# directory, so every file below such a directory was dropped from the listing.

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 -c "
from http.server import HTTPServer, BaseHTTPRequestHandler

PAGES = {
    '/d/': (b'<a href=\"a%20b/\">a b/</a>\n<a href=\"plain/\">plain/</a>\n', 'text/html'),
    '/d/a%20b/': (b'<a href=\"part1.tsv\">part1.tsv</a>\n', 'text/html'),
    '/d/a%20b/part1.tsv': (b'1\n', 'text/plain'),
    '/d/plain/': (b'<a href=\"part2.tsv\">part2.tsv</a>\n', 'text/html'),
    '/d/plain/part2.tsv': (b'2\n', 'text/plain'),
}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, with_body):
        data, content_type = PAGES.get(self.path.split('?')[0], (None, None))
        if data is None:
            self.send_response(404)
            self.end_headers()
            if with_body:
                self.wfile.write(b'Not Found')
            return
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        if with_body:
            self.wfile.write(data)

    def do_HEAD(self):
        self.respond(False)

    def do_GET(self):
        self.respond(True)

server = HTTPServer(('127.0.0.1', 0), Handler)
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

BASE_URL="http://127.0.0.1:${HTTP_PORT}/d"

$CLICKHOUSE_CLIENT -q "
SET allow_url_wildcard_from_index_pages = 1;
SET use_hive_partitioning = 0;
SET http_max_tries = 1;

SELECT '-- a glob in a percent-encoded directory';
SELECT _file, x FROM url('${BASE_URL}/a%20b/*.tsv', TSV, 'x UInt64') SETTINGS enable_url_encoding = 1;
SELECT _file, x FROM url('${BASE_URL}/a%20b/*.tsv', TSV, 'x UInt64') SETTINGS enable_url_encoding = 0;

SELECT '-- a recursive glob through a percent-encoded directory';
SELECT _file, x FROM url('${BASE_URL}/**.tsv', TSV, 'x UInt64') ORDER BY x;
"
