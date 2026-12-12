#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

# A database with `catalog_type = 'horizon'` (Snowflake Horizon), in both of its authentication modes:
# - `catalog_credential`: the whole value is the client secret of the OAuth token request, also when it has
#   colons, and the request has no `client_id`;
# - `auth_header`: a ready bearer token.
# `ALTER DATABASE ... MODIFY SETTING` replaces the secret or the token of a database that is in use.
# A mock catalog stands in for Horizon.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_horizon"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# The token route refuses a request that has a `client_id` or a scope without `session:role:`, as Horizon
# does. A token request with a new secret revokes the tokens of the older secret. All other routes need a
# valid token, or one of the two ready tokens `pre1` and `pre2`.
# `GET /log` returns the token requests and, in order, the distinct tokens of the namespace listings.
python3 -u -c "
import json, sys, threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs

PREFIX = '/polaris/api/catalog'
lock = threading.Lock()
issued = {}        # token -> secret
current_secret = None
token_requests = []
listing_tokens = []

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_body(self):
        if 'chunked' in self.headers.get('Transfer-Encoding', '').lower():
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                if size == 0:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
            return b''.join(chunks)
        return self.rfile.read(int(self.headers.get('Content-Length') or 0))

    def do_POST(self):
        global current_secret
        path = urlsplit(self.path).path
        if path != PREFIX + '/v1/oauth/tokens':
            return self.reply(404, {})
        form = {k: v[0] for k, v in parse_qs(self.read_body().decode()).items()}
        with lock:
            token_requests.append(' '.join(k + '=' + form[k] for k in sorted(form)))
            if 'client_id' in form or not form.get('scope', '').startswith('session:role:'):
                return self.reply(400, {'error': 'invalid_scope'})
            current_secret = form.get('client_secret')
            token = 'tok_%d' % (len(issued) + 1)
            issued[token] = current_secret
        self.reply(200, {'access_token': token, 'token_type': 'Bearer', 'expires_in': 3600})

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == '/log':
            with lock:
                return self.reply(200, {'token_requests': token_requests, 'listing_tokens': listing_tokens})
        token = self.headers.get('Authorization', '')[len('Bearer '):]
        with lock:
            valid = token in ('pre1', 'pre2') or (token in issued and issued[token] == current_secret)
        if not valid or not url.path.startswith(PREFIX):
            return self.reply(401, {'error': {'message': 'Not authorized', 'type': 'NotAuthorizedException', 'code': 401}})
        path = url.path[len(PREFIX):]
        if path == '/v1/config':
            return self.reply(200, {'defaults': {}, 'overrides': {}})
        if path == '/v1/namespaces':
            if 'parent' in parse_qs(url.query):
                return self.reply(200, {'namespaces': []})
            with lock:
                if token not in listing_tokens:
                    listing_tokens.append(token)
            return self.reply(200, {'namespaces': [['PUBLIC']]})
        if path == '/v1/namespaces/PUBLIC/tables':
            return self.reply(200, {'identifiers': [{'namespace': ['PUBLIC'], 'name': 'test_table'}]})
        self.reply(404, {'error': {'message': 'Not found', 'type': 'NoSuchTableException', 'code': 404}})

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" &
MOCK_PID=$!

cleanup() {
    for mode in secret token; do
        ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_${mode}" 2>/dev/null
    done
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"
URL="http://127.0.0.1:${PORT}/polaris/api/catalog"

echo "-- client secret"
${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB}_secret ENGINE = DataLakeCatalog('${URL}')
    SETTINGS catalog_type = 'horizon', warehouse = 'ICEBERG_TEST_DB',
             catalog_credential = 'ver:1-hint:abc:secret1', auth_scope = 'session:role:DATA_ENGINEER'"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_secret"
${CLICKHOUSE_CLIENT} --query "ALTER DATABASE ${DB}_secret MODIFY SETTING catalog_credential = 'ver:1-hint:abc:secret2'"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_secret"

echo "-- ready token"
${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB}_token ENGINE = DataLakeCatalog('${URL}')
    SETTINGS catalog_type = 'horizon', warehouse = 'ICEBERG_TEST_DB', auth_header = 'Authorization: Bearer pre1'"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_token"
${CLICKHOUSE_CLIENT} --query "ALTER DATABASE ${DB}_token MODIFY SETTING auth_header = 'Authorization: Bearer pre2'"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_token"

echo "-- what the catalog received"
${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/log" | python3 -c "
import json, sys
log = json.load(sys.stdin)
for request in log['token_requests']:
    print('token request:', request)
print('tokens of the namespace listings:', ' '.join(log['listing_tokens']))
"
# Temporary line to make the flaky check run this test.
