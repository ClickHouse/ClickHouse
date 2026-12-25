#!/usr/bin/env bash
# Tags: no-fasttest

# With `region` set to the bucket's region, a `301` from `https://s3.amazonaws.com` sends the requests to `s3.<region>.amazonaws.com`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")
CONFIG_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.xml")

python3 -c "
import threading
import urllib.parse
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

REDIRECT = b'<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>PermanentRedirect</Code><Message>redirect</Message><Endpoint>bucket.s3.amazonaws.com</Endpoint></Error>'
LISTING = b'<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>bucket</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>'
OBJECT = {'ETag': '\"0\"', 'Last-Modified': 'Wed, 01 Jan 2020 00:00:00 GMT'}

requests = set()
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def answer(self, code, headers, body = b'', length = None):
        self.send_response(code)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header('Content-Length', str(len(body) if length is None else length))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def reply(self):
        if self.path == '/log':
            with lock:
                body = ''.join(line + '\n' for line in sorted(requests)).encode()
            self.answer(200, {}, body)
            return

        url = urllib.parse.urlsplit(self.path)
        with lock:
            requests.add(f'{self.command} {url.hostname} {url.path}')

        if url.hostname == 's3.amazonaws.com':
            self.answer(301, {'x-amz-bucket-region': 'eu-central-1', 'Content-Type': 'application/xml'}, REDIRECT)
        elif self.command == 'HEAD':
            self.answer(200, OBJECT, length = 2)
        elif 'list-type' in url.query:
            self.answer(200, {'Content-Type': 'application/xml'}, LISTING)
        else:
            self.answer(200, OBJECT, b'1\n')

    do_GET = do_HEAD = reply

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
PROXY_PID=$!

trap 'kill $PROXY_PID 2>/dev/null; wait $PROXY_PID 2>/dev/null; rm -f "$PORT_FILE" "$CONFIG_FILE"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
PROXY_PORT=$(cat "$PORT_FILE")
[ -n "$PROXY_PORT" ] || { echo 'the proxy did not start'; exit 1; }

# On 26.10 an `<s3>` section given only on the command line is ignored, so it goes into a config file.
cat > "$CONFIG_FILE" <<'EOF'
<clickhouse>
    <s3>
        <bucket>
            <endpoint>https://s3.amazonaws.com/bucket/</endpoint>
            <region>eu-central-1</region>
        </bucket>
    </s3>
</clickhouse>
EOF

https_proxy="http://127.0.0.1:${PROXY_PORT}" no_proxy="" ${CLICKHOUSE_LOCAL} --config-file "$CONFIG_FILE" --query "SELECT * FROM s3('https://s3.amazonaws.com/bucket/data.csv', NOSIGN, 'CSV', 'x UInt8')" \
    -- --proxy.disable_tunneling_for_https_requests_over_http_proxy=1
${CLICKHOUSE_CURL} -sS "http://127.0.0.1:${PROXY_PORT}/log"
