#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# A mutation reads `a.b` as table `b` of database `a`, also when the subqueries of `IN` and `exists` are executed
# on the initiator and the current database is a data lake catalog that has a table `a.b`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")
DL=${CLICKHOUSE_DATABASE}_dl
NS=${CLICKHOUSE_DATABASE}_ns

# An Iceberg REST catalog that has a table `tbl` in every namespace.
python3 - "$PORT_FILE" <<'EOF' &
import json, sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

table = json.dumps({
    'metadata-location': 's3://bucket/tbl/metadata/v1.metadata.json',
    'metadata': {
        'format-version': 2,
        'location': 's3://bucket/tbl',
        'current-schema-id': 0,
        'schemas': [{'type': 'struct', 'schema-id': 0, 'fields': [{'id': 1, 'name': 'k', 'required': False, 'type': 'long'}]}],
    },
}).encode()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parts = self.path.split('?')[0].strip('/').split('/')
        body, code = b'{}', 404
        if parts == ['v1', 'config']:
            body, code = b'{"defaults": {}, "overrides": {}}', 200
        elif len(parts) == 5 and parts[:2] == ['v1', 'namespaces'] and parts[3:] == ['tables', 'tbl']:
            body, code = table, 200
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
EOF
HTTP_PID=$!

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    rm -f "$PORT_FILE"
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DL}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${NS}" 2>/dev/null
}
trap cleanup EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the catalog server did not start'; exit 1; }

${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
    CREATE DATABASE ${DL} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/v1')
    SETTINGS catalog_type = 'rest', warehouse = 'wh'"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${NS}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${NS}.tbl (k Int64) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${NS}.tbl VALUES (1)"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (k Int64, v UInt64) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t VALUES (1, 0), (2, 0)"

${CLICKHOUSE_CLIENT} --enable_table_namespaces=1 --mutations_execute_subqueries_on_initiator=1 --mutations_sync=2 --query "
    USE ${DL};
    ALTER TABLE ${CLICKHOUSE_DATABASE}.t UPDATE v = v + 1 WHERE k IN (SELECT k FROM ${NS}.tbl);
    ALTER TABLE ${CLICKHOUSE_DATABASE}.t UPDATE v = v + 10 WHERE exists(SELECT 1 FROM ${NS}.tbl);"

${CLICKHOUSE_CLIENT} --query "SELECT k, v FROM t ORDER BY k"
${CLICKHOUSE_CLIENT} --query "SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't' ORDER BY mutation_id"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
