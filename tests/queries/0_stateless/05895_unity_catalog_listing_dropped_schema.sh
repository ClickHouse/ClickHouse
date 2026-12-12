#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# The listing of a Unity catalog skips a schema that another client dropped between the listing of the schemas
# and the listing of its tables: the table listing answers 404, and so does the probe of the schema. If the
# schema still exists, the 404 of the table listing means something else and fails the query. Both Unity
# implementations.

# The failing queries are logged by the server, keep it off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

# Both catalogs advertise the schemas `alive` and `doomed`, and the table listing of `doomed` answers 404. In the
# catalog `gone` the schema `doomed` answers 404 as well; in the catalog `probe` it is still there.
python3 -c "
import json
from urllib.parse import urlsplit, parse_qs
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

PREFIX = '/api/2.1/unity-catalog'
catalogs = ('gone', 'probe')

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        params = parse_qs(url.query)
        catalog = params.get('catalog_name', [''])[0]
        schema = params.get('schema_name', [''])[0]
        body, code = {'error_code': 'NOT_FOUND', 'message': 'not found'}, 404
        if url.path == PREFIX + '/schemas' and catalog in catalogs:
            body, code = {'schemas': [{'name': s, 'catalog_name': catalog, 'full_name': catalog + '.' + s}
                                      for s in ('alive', 'doomed')]}, 200
        elif url.path == PREFIX + '/tables' and catalog in catalogs and schema == 'alive':
            body, code = {'tables': [{'name': 't', 'data_source_format': 'DELTA', 'storage_location': 's3://bucket/t'}]}, 200
        elif url.path == PREFIX + '/schemas/probe.doomed':
            body, code = {'name': 'doomed', 'catalog_name': 'probe', 'full_name': 'probe.doomed'}, 200
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
HTTP_PID=$!

DB="${CLICKHOUSE_DATABASE}_unity"

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    rm -f "$PORT_FILE"
    for v2 in 0 1; do
        for wh in gone probe; do
            ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_${wh}_${v2}" 2>/dev/null
        done
    done
}
trap cleanup EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the catalog server did not start'; exit 1; }

for v2 in 0 1; do
    echo "use_unity_catalog_v2 = ${v2}"
    for wh in gone probe; do
        ${CLICKHOUSE_CLIENT} --allow_database_unity_catalog=1 --query "
            CREATE DATABASE ${DB}_${wh}_${v2} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/api/2.1/unity-catalog')
            SETTINGS catalog_type = 'unity', warehouse = '${wh}', use_unity_catalog_v2 = ${v2}, vended_credentials = 0"
    done
    ${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_gone_${v2}"
    ${CLICKHOUSE_CLIENT} --show_data_lake_catalogs_in_system_tables=1 --query "SELECT name FROM system.tables WHERE database = '${DB}_gone_${v2}'"
    result=$(${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_probe_${v2}" 2>&1)
    echo "probe: $(grep -o -m1 -E 'HTTP status code: 404|\([A-Z_]+\)$' <<< "$result" | paste -sd ' ')"
done
