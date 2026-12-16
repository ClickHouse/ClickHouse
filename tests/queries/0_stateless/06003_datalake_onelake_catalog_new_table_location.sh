#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

# A database with `catalog_type = 'onelake'` (Microsoft OneLake) and the client credentials of an application:
# - `CREATE TABLE` without a table engine works in a namespace whose location has no scheme, as OneLake
#   can report it (`<workspace>/<path>`), and in a namespace with a full `abfss://` location;
# - `ALTER DATABASE ... MODIFY SETTING` replaces the client credentials of a database that is in use;
# - `DROP TABLE` removes the table from the catalog.
# A mock stands in for the catalog and for the token service. No query reads or writes table data.
# `SHOW CREATE TABLE` masks the container of an `abfss://` location, so the test replaces this part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With parallel replicas a table of the catalog is a cluster storage, and that storage reads the table from
# Azure when it is built. The test has no storage behind the catalog, so it keeps the plain storage.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --parallel_replicas_for_cluster_engines=0"

DB="${CLICKHOUSE_DATABASE}_onelake"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# The token service gives a token to a client that sends its secret. The catalog needs a token of the
# token service. As OneLake does, the catalog chooses the location of a new table itself.
# `GET /state` returns the distinct token requests, the client of the latest catalog request and the drops.
python3 -u -c "
import json, sys, threading, uuid
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs

STORAGE = 'abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/'
secrets = {'client1': 'secret1', 'client2': 'secret2'}
namespace_locations = {'plain': 'ws/lh.Lakehouse/Tables/plain', 'full': STORAGE + 'full'}
lock = threading.Lock()
issued = {}        # token -> client
tables = {}
state = {'token_requests': [], 'last_client': None, 'drops': []}

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj=None):
        body = json.dumps(obj).encode() if obj is not None else b''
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

    def handle_request(self):
        parts = urlsplit(self.path).path.strip('/').split('/')
        body = self.read_body().decode() if self.command == 'POST' else ''
        with lock:
            if parts == ['state']:
                return self.reply(200, state)
            if parts == ['token']:
                form = {k: v[0] for k, v in parse_qs(body).items()}
                client = form.get('client_id')
                if client not in secrets or form.get('client_secret') != secrets[client]:
                    return self.reply(401, {'error': 'invalid_client'})
                request = 'client %s, scope %s' % (client, form.get('scope'))
                if request not in state['token_requests']:
                    state['token_requests'].append(request)
                token = 'token_%d' % (len(issued) + 1)
                issued[token] = client
                return self.reply(200, {'access_token': token, 'token_type': 'Bearer', 'expires_in': 3600})

            token = self.headers.get('Authorization', '')[len('Bearer '):]
            if token not in issued or parts[0] != 'v1':
                return self.reply(401, {'error': {'message': 'Not authorized', 'type': 'NotAuthorizedException', 'code': 401}})
            state['last_client'] = issued[token]
            if parts == ['v1', 'config']:
                return self.reply(200, {'defaults': {}, 'overrides': {}})
            if len(parts) == 3 and parts[:2] == ['v1', 'namespaces'] and parts[2] in namespace_locations:
                return self.reply(200, {'namespace': [parts[2]], 'properties': {'location': namespace_locations[parts[2]]}})
            if len(parts) == 4 and parts[:2] == ['v1', 'namespaces'] and parts[3] == 'tables' and self.command == 'POST':
                request = json.loads(body)
                location = STORAGE + parts[2] + '/' + request['name']
                tables[(parts[2], request['name'])] = {
                    'metadata-location': location + '/metadata/v1.metadata.json',
                    'metadata': {'format-version': 2, 'table-uuid': str(uuid.uuid5(uuid.NAMESPACE_URL, location)), 'location': location,
                                 'last-sequence-number': 0, 'last-updated-ms': 1700000000000,
                                 'last-column-id': max(field['id'] for field in request['schema']['fields']),
                                 'default-spec-id': 0, 'partition-specs': [{'spec-id': 0, 'fields': []}], 'last-partition-id': 999,
                                 'default-sort-order-id': 0, 'sort-orders': [{'order-id': 0, 'fields': []}],
                                 'current-schema-id': 0, 'schemas': [request['schema']]}}
                return self.reply(200, tables[(parts[2], request['name'])])
            if len(parts) == 5 and parts[:2] == ['v1', 'namespaces'] and parts[3] == 'tables' and (parts[2], parts[4]) in tables:
                if self.command == 'DELETE':
                    del tables[(parts[2], parts[4])]
                    state['drops'].append('%s.%s' % (parts[2], parts[4]))
                    return self.reply(204)
                return self.reply(200, tables[(parts[2], parts[4])])
        self.reply(404, {'error': {'message': 'Not found', 'type': 'NoSuchTableException', 'code': 404}})

    do_GET = do_HEAD = do_POST = do_DELETE = handle_request

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" &
MOCK_PID=$!

cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}" 2>/dev/null
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"

mock_state() {
    ${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/state" | python3 -c "
import json, sys
value = json.load(sys.stdin)['$1']
print('\n'.join(value) if isinstance(value, list) else value)"
}

${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1')
    SETTINGS catalog_type = 'onelake', warehouse = 'ws/lh', onelake_tenant_id = 'tenant', onelake_client_id = 'client1',
             onelake_client_secret = 'secret1', oauth_server_uri = 'http://127.0.0.1:${PORT}/token'"

for namespace in plain full; do
    echo "-- a new table in namespace ${namespace}"
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${DB}.\`${namespace}.t\` (x String)"
    ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${DB}.\`${namespace}.t\`"
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${DB}.\`${namespace}.t\` FORMAT TSVRaw" | sed -e "s/${DB}/db/" -e "s,abfss://[^@]*@,abfss://CONTAINER@,"
done

echo "-- new client credentials"
echo "client of the latest catalog request: $(mock_state last_client)"
${CLICKHOUSE_CLIENT} --query "ALTER DATABASE ${DB} MODIFY SETTING onelake_client_id = 'client2', onelake_client_secret = 'secret2'"
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${DB}.\`plain.t\`"
echo "client of the latest catalog request: $(mock_state last_client)"
mock_state token_requests

echo "-- drop"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${DB}.\`plain.t\`"
${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${DB}.\`plain.t\`"
echo "dropped in the catalog: $(mock_state drops)"
