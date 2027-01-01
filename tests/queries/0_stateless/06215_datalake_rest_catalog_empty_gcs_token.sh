#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# An empty `gcs.oauth2.token` in the config of a loaded table does not hide the S3 credentials and the `s3.endpoint`
# next to it.

# The failing query is logged by the server, keep it off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

# The catalog and the object storage in one server: a load of table `t` returns a `gs://` location with S3 credentials,
# an `s3.endpoint` pointing back here and an empty GCS token. The storage refuses a bearer token. With
# `snapshot_loading_mode = 'refs'` the query reads the metadata file from the storage.
python3 -c "
import json
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

metadata = {
    'format-version': 2, 'last-column-id': 1, 'last-sequence-number': 0, 'last-updated-ms': 1700000000000,
    'table-uuid': '22222222-3333-4444-5555-666666666666', 'location': 'gs://bucket/table', 'current-schema-id': 0,
    'schemas': [{'type': 'struct', 'schema-id': 0, 'fields': [{'id': 1, 'name': 'id', 'required': False, 'type': 'int'}]}],
    'partition-specs': [{'spec-id': 0, 'fields': []}], 'default-spec-id': 0, 'last-partition-id': 999,
    'properties': {}, 'snapshots': [], 'snapshot-log': [], 'metadata-log': [],
    'sort-orders': [{'order-id': 0, 'fields': []}], 'default-sort-order-id': 0, 'refs': {},
}

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split('?')[0]
        if path.endswith('/v1/config'):
            return self.respond({'defaults': {}, 'overrides': {}})
        if path.endswith('/v1/namespaces/ns/tables/t'):
            config = {
                's3.access-key-id': 'key', 's3.secret-access-key': 'secret',
                's3.endpoint': 'http://127.0.0.1:%d/storage' % self.server.server_port, 'gcs.oauth2.token': ''}
            return self.respond({'metadata-location': 'gs://bucket/table/metadata/v1.metadata.json', 'metadata': metadata, 'config': config})
        if path.startswith('/storage/'):
            if self.headers.get('Authorization', '').startswith('Bearer'):
                return self.respond({}, 403)
            return self.respond(metadata)
        return self.respond({}, 404)

    def do_HEAD(self):
        self.do_GET()

    def respond(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(data)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
HTTP_PID=$!

DB="${CLICKHOUSE_DATABASE}_rest"

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    rm -f "$PORT_FILE"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}" 2>/dev/null
}
trap cleanup EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the catalog server did not start'; exit 1; }

${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}')
    SETTINGS catalog_type = 'rest', warehouse = 'demo', snapshot_loading_mode = 'refs'"
${CLICKHOUSE_CLIENT} --s3_max_single_read_retries=1 --query "SELECT count() FROM ${DB}.\`ns.t\`" 2>&1 | grep -o -m1 -E '^0$|S3_ERROR'
