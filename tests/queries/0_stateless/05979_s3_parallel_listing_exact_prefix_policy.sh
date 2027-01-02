#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 support

# A bucket policy can restrict `s3:ListBucket` by the parameters of the request: allow it only for one exact
# prefix, only without a delimiter, or only with a certain number of keys per page. The serial listing of a
# globbed S3 path requests only the fixed prefix of the glob, without a delimiter, `s3_list_object_keys_size`
# keys per page, so it works with such a policy. The parallel listing (`s3_list_object_parallelism` > 1) lists
# every "directory" with a request of its own, with a delimiter, and probes a keyspace split with a request for
# one key, which such a policy refuses. It starts as the serial listing does, though, with its first two pages:
# a listing that fits in them is done with these requests alone, and then the policy does not matter.
# A listing of more pages fails, and the error says which setting helps.
#
# The server below mimics S3 buckets with such policies: `exactprefix` lists the prefix `projects/year=` only,
# `nodelimiter` lists any prefix, but only without a delimiter, `maxkeys` lists only two keys per page, and
# `maxkeys10001` only 10001 keys per page, which is more than the parallel listing asks for by itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 -c "
import sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs, unquote
from xml.sax.saxutils import escape

BUCKETS = {
    'exactprefix': {
        'projects/year=2022/data.csv': b'1\n',
        'projects/year=2023/data.csv': b'10\n',
        'projects/year=2024/data.csv': b'100\n',
        'projects/year=2025/data.csv': b'1000\n',
        'projects/year=2026/data.csv': b'10000\n',
    },
    'nodelimiter': {
        'flat/a0.csv': b'1\n',
        'flat/a1.csv': b'10\n',
        'flat/a2.csv': b'100\n',
        'flat/a3.csv': b'1000\n',
        'flat/a4.csv': b'10000\n',
    },
    'maxkeys': {
        'flat/a0.csv': b'1\n',
        'flat/a1.csv': b'10\n',
        'flat/a2.csv': b'100\n',
        'flat/a3.csv': b'1000\n',
        'flat/a4.csv': b'10000\n',
        'flat/a5.csv': b'100000\n',
        'flat/a6.csv': b'1000000\n',
    },
}
BUCKETS['maxkeys10001'] = BUCKETS['maxkeys']

def allowed(bucket, query):
    if bucket == 'exactprefix':
        return query.get('prefix', [''])[0] == 'projects/year='
    if bucket == 'nodelimiter':
        return 'delimiter' not in query
    return query.get('max-keys', [''])[0] == ('10001' if bucket == 'maxkeys10001' else '2')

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

    def list(self, bucket, query, with_body):
        if not allowed(bucket, query):
            body = ('<?xml version=\"1.0\" encoding=\"UTF-8\"?>'
                '<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>')
            self.send(403, 'application/xml', body.encode(), with_body)
            return
        objects = BUCKETS[bucket]
        prefix = query.get('prefix', [''])[0]
        delimiter = query.get('delimiter', [''])[0]
        after = query.get('continuation-token', query.get('start-after', ['']))[0]
        max_keys = int(query.get('max-keys', ['1000'])[0])
        # As S3 does: the keys below the prefix are grouped by the delimiter into common prefixes, the keys and
        # the common prefixes are returned together in the order of the keys, and both count towards the limit.
        # The continuation token is the last key that the page covers.
        entries = []
        truncated = False
        last = ''
        for key in sorted(k for k in objects if k.startswith(prefix) and k > after):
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
            '<Name>' + bucket + '</Name><Prefix>' + escape(prefix) + '</Prefix>'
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
                    '<ETag>&quot;etag&quot;</ETag><Size>' + str(len(objects[name])) + '</Size>'
                    '<StorageClass>STANDARD</StorageClass></Contents>')
        body += '</ListBucketResult>'
        self.send(200, 'application/xml', body.encode(), with_body)

    def respond(self, with_body):
        url = urlsplit(self.path)
        query = parse_qs(url.query, keep_blank_values=True)
        bucket, _, key = unquote(url.path).lstrip('/').partition('/')
        if bucket not in BUCKETS:
            self.send(404, 'application/xml', b'', with_body)
            return
        if not key and 'list-type' in query:
            self.list(bucket, query, with_body)
            return
        if key not in BUCKETS[bucket]:
            self.send(404, 'application/xml', b'', with_body)
            return
        data = BUCKETS[bucket][key]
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

class Server(ThreadingHTTPServer):
    # A query that fails on listing drops the connections that are reading the files listed so far.
    def handle_error(self, request, client_address):
        pass

server = Server(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" "${PORT_FILE}" &
HTTP_PID=$!
trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the HTTP server did not start'; exit 1; }

function list()
{
    local path=$1
    local settings=$2
    local out
    out=$(${CLICKHOUSE_LOCAL} --query "
        SELECT count(), sum(x) FROM s3('http://127.0.0.1:${HTTP_PORT}/${path}', 'test', 'testtest', 'CSV', 'x UInt64')
        SETTINGS use_hive_partitioning = 0, ${settings};" 2>&1)
    if [[ "$out" =~ ^[0-9]+[[:space:]][0-9]+$ ]]; then
        echo "$out"
        return
    fi
    # The "directories" are listed concurrently, so the error can be about any of them: only the parts of the
    # message that do not depend on it are shown.
    for pattern in \
        'S3_ERROR' \
        'Could not list objects in bucket' \
        'Access Denied' \
        "with the delimiter '/', 2 keys per page, while the serial listing requests only the prefix" \
        "the parallel listing requests the prefix 'flat/' with the delimiter '/', 2 keys per page" \
        "the parallel listing requests the prefix 'flat/' with the delimiter '/', 1 keys per page" \
        "the serial listing requests only the prefix 'projects/year=' without a delimiter, 2 keys per page" \
        "the serial listing requests only the prefix 'flat/' without a delimiter, 2 keys per page" \
        'to use the serial listing, set s3_list_object_parallelism = 1 instead of 16'
    do
        echo "$out" | grep -o -F "$pattern" | head -n 1
    done
}

# Five files in each of these buckets: one page, two pages of three keys, three pages of two keys.
for bucket_and_glob in 'exactprefix/projects/year=*/data.csv' 'nodelimiter/flat/*.csv'; do
    echo "${bucket_and_glob}"
    echo "one page, serial"
    list "${bucket_and_glob}" "s3_list_object_parallelism = 1"
    echo "one page, parallel"
    list "${bucket_and_glob}" "s3_list_object_parallelism = 16"
    echo "two pages, serial"
    list "${bucket_and_glob}" "s3_list_object_keys_size = 3, s3_list_object_parallelism = 1"
    echo "two pages, parallel"
    list "${bucket_and_glob}" "s3_list_object_keys_size = 3, s3_list_object_parallelism = 16"
    echo "three pages, serial"
    list "${bucket_and_glob}" "s3_list_object_keys_size = 2, s3_list_object_parallelism = 1"
    echo "three pages, parallel"
    list "${bucket_and_glob}" "s3_list_object_keys_size = 2, s3_list_object_parallelism = 16"
done

# This bucket lists only two keys per page. Seven files: the page after the two serial ones is truncated, and
# the keyspace split is probed with a request for one key.
echo "maxkeys/flat/*.csv"
echo "four pages, serial"
list 'maxkeys/flat/*.csv' "s3_list_object_keys_size = 2, s3_list_object_parallelism = 1"
echo "four pages, parallel"
list 'maxkeys/flat/*.csv' "s3_list_object_keys_size = 2, s3_list_object_parallelism = 16"

# This bucket lists only 10001 keys per page. The requests that the parallel listing shares with the serial one
# ask for the number of keys that is set, as the serial listing does, although the other ones ask for 10000 at most.
echo "maxkeys10001/flat/*.csv"
echo "one page, serial"
list 'maxkeys10001/flat/*.csv' "s3_list_object_keys_size = 10001, s3_list_object_parallelism = 1"
echo "one page, parallel"
list 'maxkeys10001/flat/*.csv' "s3_list_object_keys_size = 10001, s3_list_object_parallelism = 16"
