#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 support

# A bucket policy can allow `s3:ListBucket` only for one exact prefix. The serial listing of a globbed S3 path
# requests only the fixed prefix of the glob, so it works with such a policy for that prefix. The parallel
# listing (`s3_list_object_parallelism` > 1) lists every "directory" with a request of its own, which such a
# policy refuses. It starts with the first request of the serial listing, though: a listing that fits in one page
# (`s3_list_object_keys_size`) is done with that request alone, and then the policy does not matter. A listing of
# several pages fails, and the error says which setting helps.
#
# The server below mimics an S3 bucket with such a policy: it lists the prefix `projects/year=` only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

HTTP_PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
")

python3 -c "
import sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs, unquote
from xml.sax.saxutils import escape

ALLOWED_PREFIX = 'projects/year='

OBJECTS = {
    'projects/year=2024/data.csv': b'1\n',
    'projects/year=2025/data.csv': b'10\n',
    'projects/year=2026/data.csv': b'100\n',
}

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def send(self, status, content_type, body, with_body, headers=()):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        if with_body:
            self.wfile.write(body)

    def list(self, query, with_body):
        prefix = query.get('prefix', [''])[0]
        if prefix != ALLOWED_PREFIX:
            body = ('<?xml version=\"1.0\" encoding=\"UTF-8\"?>'
                '<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>')
            self.send(403, 'application/xml', body.encode(), with_body)
            return
        delimiter = query.get('delimiter', [''])[0]
        after = query.get('continuation-token', query.get('start-after', ['']))[0]
        max_keys = int(query.get('max-keys', ['1000'])[0])
        # As S3 does: the keys below the prefix are grouped by the delimiter into common prefixes, the keys and
        # the common prefixes are returned together in the order of the keys, and both count towards the limit.
        # The continuation token is the last key that the page covers.
        entries = []
        truncated = False
        last = ''
        for key in sorted(k for k in OBJECTS if k.startswith(prefix) and k > after):
            pos = key.find(delimiter, len(prefix)) if delimiter else -1
            entry = (key[:pos + len(delimiter)], True) if pos != -1 else (key, False)
            if not entries or entries[-1] != entry:
                if len(entries) == max_keys:
                    truncated = True
                    break
                entries.append(entry)
            last = key
        body = ('<?xml version=\"1.0\" encoding=\"UTF-8\"?>'
            '<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">'
            '<Name>test</Name><Prefix>' + escape(prefix) + '</Prefix>'
            '<KeyCount>' + str(len(entries)) + '</KeyCount><MaxKeys>' + str(max_keys) + '</MaxKeys>'
            '<IsTruncated>' + ('true' if truncated else 'false') + '</IsTruncated>')
        if delimiter:
            body += '<Delimiter>' + escape(delimiter) + '</Delimiter>'
        if truncated:
            body += '<NextContinuationToken>' + escape(last) + '</NextContinuationToken>'
        for name, is_common_prefix in entries:
            if is_common_prefix:
                body += '<CommonPrefixes><Prefix>' + escape(name) + '</Prefix></CommonPrefixes>'
            else:
                body += ('<Contents><Key>' + escape(name) + '</Key><LastModified>2026-12-01T00:00:00.000Z</LastModified>'
                    '<ETag>&quot;etag&quot;</ETag><Size>' + str(len(OBJECTS[name])) + '</Size>'
                    '<StorageClass>STANDARD</StorageClass></Contents>')
        body += '</ListBucketResult>'
        self.send(200, 'application/xml', body.encode(), with_body)

    def respond(self, with_body):
        url = urlsplit(self.path)
        query = parse_qs(url.query, keep_blank_values=True)
        path = unquote(url.path)
        if path.rstrip('/') == '/test' and 'list-type' in query:
            self.list(query, with_body)
            return
        key = path[len('/test/'):] if path.startswith('/test/') else None
        if key not in OBJECTS:
            self.send(404, 'application/xml', b'', with_body)
            return
        data = OBJECTS[key]
        headers = [('Accept-Ranges', 'bytes'), ('Last-Modified', 'Tue, 01 Dec 2026 00:00:00 GMT'), ('ETag', '\"etag\"')]
        rng = self.headers.get('Range')
        status = 200
        if rng and data:
            begin, end = rng.split('=')[1].split('-')
            begin = int(begin)
            end = min(int(end), len(data) - 1) if end else len(data) - 1
            headers.append(('Content-Range', 'bytes %d-%d/%d' % (begin, end, len(data))))
            data = data[begin:end + 1]
            status = 206
        self.send(status, 'text/csv', data, with_body, headers)

    def do_HEAD(self):
        self.respond(False)

    def do_GET(self):
        self.respond(True)

ThreadingHTTPServer(('127.0.0.1', int(sys.argv[1])), Handler).serve_forever()
" "${HTTP_PORT}" &
HTTP_PID=$!
trap "kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null" EXIT

for _ in $(seq 1 50); do
    curl -s "http://127.0.0.1:$HTTP_PORT/test/projects/year=2024/data.csv" -o /dev/null 2>/dev/null && break
    sleep 0.1
done

function list()
{
    local settings=$1
    local out
    out=$(${CLICKHOUSE_LOCAL} --query "
        SELECT count(), sum(x) FROM s3('http://127.0.0.1:${HTTP_PORT}/test/projects/year=*/data.csv', 'test', 'testtest', 'CSV', 'x UInt64')
        SETTINGS use_hive_partitioning = 0, ${settings};" 2>&1)
    if [[ "$out" =~ ^[0-9]+[[:space:]][0-9]+$ ]]; then
        echo "$out"
        return
    fi
    # The "directories" are listed concurrently, so the error is about any of them: only its fixed parts are shown.
    for pattern in \
        'S3_ERROR' \
        'Access Denied' \
        'with a request of its own' \
        "the serial listing requests only the prefix 'projects/year='" \
        's3_list_object_parallelism = 1 instead of 16'
    do
        echo "$out" | grep -o -F "$pattern" | head -n 1
    done
}

echo "one page, serial"
list "s3_list_object_parallelism = 1"
echo "one page, parallel"
list "s3_list_object_parallelism = 16"

echo "several pages, serial"
list "s3_list_object_keys_size = 2, s3_list_object_parallelism = 1"
echo "several pages, parallel"
list "s3_list_object_keys_size = 2, s3_list_object_parallelism = 16"
