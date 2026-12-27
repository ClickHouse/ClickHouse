#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3 and Azure.

# The "Too many redirects" error shows where the last redirect, which was not followed, leads to: in quotes, with the
# credentials hidden and the unusual characters escaped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

# `/<case>...` redirects to `/second/<case>`, and that one redirects to the final location of the case.
python3 - "$PORT_FILE" <<'EOF' &
import base64
import sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

class Handler(BaseHTTPRequestHandler):
    def redirect(self):
        host = b'127.0.0.1:%d' % self.server.server_address[1]
        scheme, _, token = self.headers.get('Authorization', '').partition(' ')
        password = base64.b64decode(token).partition(b':')[2] if scheme == 'Basic' else b''
        signature = self.path.partition('sig=')[2]
        locations = {
            'plain': b'http://' + host + b'/third/plain',
            'relative': b"data.csv?x='1'",
            # ESC, a byte that is not UTF-8, a right-to-left override, and a newline as an encoded word of RFC 2047.
            'unusual': b'http://user:NotShownPassword@' + host + b"/third?a='b\\c\x1b[31m\xff\xe2\x80\xae=?UTF-8?B?Cg==?=&sig=NotShownSignature",
            # A server can repeat the credentials that it received.
            'echo': b'http://' + host + f'/third/{token}/{signature}'.encode(),
            'password': b'third/' + password,
            # Or the ones that an earlier request of the same chain received.
            'signed': b'http://' + host + b'/second/unsigned?sig=NotShownSignature',
            'unsigned': b'http://' + host + b'/second/repeated',
            'repeated': b'http://' + host + b'/third/NotShownSignature',
        }
        path = self.path.split('?')[0].split('/')
        location = locations[path[2]] if path[1] == 'second' else b'http://' + host + b'/second/' + path[1].encode()
        # Not `send_header`: it can refuse control characters.
        self.wfile.write(b'HTTP/1.1 307 Temporary Redirect\r\nContent-Length: 0\r\nConnection: close\r\nLocation: ' + location + b'\r\n\r\n')
        self.close_connection = True

    do_GET = do_HEAD = redirect

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
EOF
SERVER_PID=$!

trap 'kill $SERVER_PID 2>/dev/null; wait $SERVER_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")
[ -n "$PORT" ] || { echo 'the HTTP server did not start'; exit 1; }

function show_error()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1" \
        | grep -a -o -m1 'Too many redirects.*' \
        | sed -e 's/ You can .*//' -e 's/: while reading .*//' -e 's/\. (TOO_MANY_REDIRECTS).*//' -e "s/127\.0\.0\.1:${PORT}/127.0.0.1:PORT/g"
}

echo "--- url"
for case in plain relative unusual; do
    show_error "SELECT * FROM url('http://127.0.0.1:${PORT}/${case}', 'LineAsString', 's String') SETTINGS max_http_get_redirects = 1"
done

show_error "SELECT * FROM url('http://127.0.0.1:${PORT}/second/echo?sig=NotShownSignature', 'LineAsString', 's String', headers('Authorization' = 'Bearer NotShownToken')) SETTINGS max_http_get_redirects = 0"

# The second server gets the password too, and `enable_url_encoding` would change its '$' to '%24'. A table: see the named collection below.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE redirected (s String) ENGINE = URL('http://user:NotShown\$Password@127.0.0.1:${PORT}/password', 'LineAsString')"
show_error "SELECT * FROM redirected SETTINGS max_http_get_redirects = 1, enable_url_encoding = 1"
${CLICKHOUSE_CLIENT} -q "DROP TABLE redirected"

show_error "SELECT * FROM url('http://127.0.0.1:${PORT}/second/signed', 'LineAsString', 's String') SETTINGS max_http_get_redirects = 2"

echo "--- s3"
show_error "SELECT * FROM s3('http://127.0.0.1:${PORT}/unusual/key.csv', NOSIGN, 'LineAsString', 's String') SETTINGS s3_max_redirects = 1"
show_error "SELECT * FROM s3('http://127.0.0.1:${PORT}/second/echo', NOSIGN, 'LineAsString', 's String', headers('Authorization' = 'Bearer NotShownToken')) SETTINGS s3_max_redirects = 0"
show_error "SELECT * FROM s3('http://127.0.0.1:${PORT}/second/signed', NOSIGN, 'LineAsString', 's String') SETTINGS s3_max_redirects = 2"

echo "--- azureBlobStorage"
show_error "SELECT * FROM azureBlobStorage('http://127.0.0.1:${PORT}/unusual', 'cont', 'key.csv', 'account', 'a2V5', 'LineAsString', 'auto', 's String') SETTINGS azure_max_redirects = 1, azure_sdk_max_retries = 0"

# A named collection: the values that are hidden in the text of a query are hidden in its error anyway.
COLLECTION="${CLICKHOUSE_DATABASE}_too_many_redirects"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${COLLECTION} AS connection_string = 'http://127.0.0.1:${PORT}/second?sig=NotShownSignature', container = 'echo', blob_path = 'key.csv', format = 'LineAsString', structure = 's String'"
show_error "SELECT * FROM azureBlobStorage(${COLLECTION}) SETTINGS azure_max_redirects = 0, azure_sdk_max_retries = 0"
show_error "SELECT * FROM azureBlobStorage(${COLLECTION}, container = 'unsigned') SETTINGS azure_max_redirects = 1, azure_sdk_max_retries = 1"
${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION ${COLLECTION}"
