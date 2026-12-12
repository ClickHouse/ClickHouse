#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

# What a Unity catalog database does with tables that it cannot read as Delta tables, with listing answers
# that carry an empty page token or no `tables` field, and with existence checks that the catalog refuses.
# Both implementations are checked: `use_unity_catalog_v2` 0 and 1. The old one sends the token of
# `catalog_credential`, the new one sends the header of `auth_header`. A mock Unity server stands in for the
# catalog, and no query reads table data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_unity"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# Tables of schema `s`:
# - `delta`: an external Delta table;
# - `compat`: a Delta table known only by `securable_kind`, without `data_source_format`;
# - `iceberg`: an Iceberg table;
# - `view`: a view, without a storage location and with a column of type `void`;
# - `nokind`: a table with neither `data_source_format` nor `securable_kind`.
# Schema `empty` answers its listing without a `tables` field. A table of schema `denied` answers 403.
# A table of schema `locked` answers 404, and the schema itself answers 403.
# A request without the token of the catalog answers 401.
python3 -u -c "
import json, sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs

PREFIX = '/api/2.1/unity-catalog'

def column(type_name):
    return {'name': 'c', 'nullable': True,
            'type_json': json.dumps({'name': 'c', 'type': type_name, 'nullable': True, 'metadata': {}})}

def table(name, type_name='integer', **fields):
    return dict({'name': name, 'catalog_name': 'wh', 'schema_name': 's', 'columns': [column(type_name)]}, **fields)

tables = {
    'delta': table('delta', table_type='EXTERNAL', data_source_format='DELTA', storage_location='s3://bucket/delta'),
    'compat': table('compat', securable_kind='TABLE_DELTA', storage_location='s3://bucket/compat'),
    'iceberg': table('iceberg', table_type='EXTERNAL', data_source_format='ICEBERG', storage_location='s3://bucket/iceberg'),
    'view': table('view', 'void', table_type='VIEW', securable_kind='TABLE_VIEW'),
    'nokind': table('nokind', storage_location='s3://bucket/nokind'),
}
schemas = [{'name': name, 'catalog_name': 'wh', 'full_name': 'wh.' + name} for name in ('s', 'empty')]

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        params = parse_qs(url.query)
        path = url.path[len(PREFIX):] if url.path.startswith(PREFIX) else url.path
        body, code = {}, 404
        if self.headers.get('Authorization') != 'Bearer unity_token':
            body, code = {'error_code': 'UNAUTHENTICATED'}, 401
        elif path == '/schemas':
            # An empty page token ends the listing, as an absent one does.
            body, code = {'schemas': schemas, 'next_page_token': ''}, 200
        elif path == '/tables':
            if params.get('schema_name', [''])[0] == 's':
                body, code = {'tables': list(tables.values()), 'next_page_token': ''}, 200
            else:
                code = 200
        elif path == '/tables/wh.s.Delta':
            # The catalog matches names without case: the answer carries the stored name.
            body, code = tables['delta'], 200
        elif path.startswith('/tables/wh.s.') and path[len('/tables/wh.s.'):] in tables:
            body, code = tables[path[len('/tables/wh.s.'):]], 200
        elif path == '/tables/wh.denied.t' or path == '/schemas/wh.locked':
            body, code = {'error_code': 'PERMISSION_DENIED'}, 403
        elif path == '/schemas/wh.s':
            body, code = schemas[0], 200
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" &
MOCK_PID=$!

cleanup() {
    for v2 in 0 1; do
        ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_${v2}" 2>/dev/null
    done
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"

AUTH=("catalog_credential = 'unity_token'" "auth_header = 'Authorization: Bearer unity_token'")

for v2 in 0 1; do
    echo "use_unity_catalog_v2 = ${v2}"
    db="${DB}_${v2}"
    ${CLICKHOUSE_CLIENT} --allow_database_unity_catalog=1 --query "
        CREATE DATABASE ${db} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/api/2.1/unity-catalog')
        SETTINGS catalog_type = 'unity', warehouse = 'wh', use_unity_catalog_v2 = ${v2}, vended_credentials = 0, ${AUTH[$v2]}"

    echo "-- listed tables"
    ${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${db}" | sort

    echo "-- a view and a table of unknown format are described, not read"
    for name in view nokind; do
        ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${db}.\`s.${name}\` FORMAT TSVRaw" 2>&1 \
            | grep -o -E '`c` Nullable\(Int32\)|ENGINE = Other|POCO_EXCEPTION'
        ${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${db}.\`s.${name}\`" 2>&1 \
            | grep -o -m1 -E "doesn't have storage location|table_type 'VIEW'|no information about data_source_format|POCO_EXCEPTION"
    done

    echo "-- a name that differs in case from the stored name"
    ${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${db}.\`s.Delta\`" 2>&1 | grep -o -m1 -E 'UNKNOWN_TABLE|POCO_EXCEPTION'

    echo "-- existence checks that the catalog refuses are errors, not a missing table"
    for name in denied.t locked.t; do
        ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${db}.\`${name}\`" 2>&1 \
            | grep -o -m1 -E "(tables/wh.denied.t|schemas/wh.locked). HTTP status code: 403"
    done
done
