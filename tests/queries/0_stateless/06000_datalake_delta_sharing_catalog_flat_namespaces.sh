#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

# A database with `catalog_type = 'delta_sharing'`. A Delta Sharing catalog has flat namespaces and ignores
# the `parent` filter of the namespace listing: it answers every listing with all namespaces. ClickHouse
# must not ask for child namespaces of such a catalog, or the listing never ends.
# A mock catalog stands in for Delta Sharing. It needs the bearer token of the `auth_header` setting.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_delta_sharing"
TOKEN="token_${CLICKHOUSE_DATABASE}"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# `GET /parents` returns how many namespace listings carried the `parent` filter.
python3 -u -c "
import json, sys, threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs

token = sys.argv[2]
parent_requests = 0
lock = threading.Lock()

orders = {
    'metadata-location': 's3://bucket/gold/orders/metadata/v1.metadata.json',
    'metadata': {
        'format-version': 2, 'table-uuid': '11111111-2222-3333-4444-555555555556', 'location': 's3://bucket/gold/orders',
        'last-sequence-number': 0, 'last-updated-ms': 1700000000000, 'last-column-id': 2,
        'default-spec-id': 0, 'partition-specs': [{'spec-id': 0, 'fields': []}], 'last-partition-id': 999,
        'default-sort-order-id': 0, 'sort-orders': [{'order-id': 0, 'fields': []}],
        'current-schema-id': 0,
        'schemas': [{'type': 'struct', 'schema-id': 0, 'fields': [
            {'id': 1, 'name': 'id', 'required': True, 'type': 'long'},
            {'id': 2, 'name': 'customer', 'required': False, 'type': 'string'}]}]}}
tables = {'gold': 'orders', 'silver': 'events'}

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        global parent_requests
        url = urlsplit(self.path)
        parts = url.path.strip('/').split('/')
        if parts == ['parents']:
            with lock:
                return self.reply(200, parent_requests)
        if self.headers.get('Authorization') != 'Bearer ' + token:
            return self.reply(401, {'error': {'message': 'Not authorized', 'type': 'NotAuthorizedException', 'code': 401}})
        if parts == ['v1', 'config']:
            return self.reply(200, {'defaults': {}, 'overrides': {}})
        if parts == ['v1', 'namespaces']:
            if 'parent' in parse_qs(url.query):
                with lock:
                    parent_requests += 1
            return self.reply(200, {'namespaces': [[name] for name in sorted(tables)]})
        if len(parts) == 4 and parts[:2] == ['v1', 'namespaces'] and parts[3] == 'tables' and parts[2] in tables:
            return self.reply(200, {'identifiers': [{'namespace': [parts[2]], 'name': tables[parts[2]]}]})
        if parts == ['v1', 'namespaces', 'gold', 'tables', 'orders']:
            return self.reply(200, orders)
        self.reply(404, {'error': {'message': 'Not found', 'type': 'NoSuchTableException', 'code': 404}})

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" "$TOKEN" &
MOCK_PID=$!

cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}" 2>/dev/null
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"

${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1')
    SETTINGS catalog_type = 'delta_sharing', warehouse = 'share', auth_header = 'Authorization: Bearer ${TOKEN}'"

echo "-- the listing ends and has the tables of both namespaces"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}" | sort

echo "-- the columns and the location of a table come from the catalog"
${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${DB}.\`gold.orders\` FORMAT TSVRaw" | sed "s/${DB}/db/"

echo "namespace listings with a parent filter: $(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/parents")"
