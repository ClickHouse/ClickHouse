#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# A page of a Unity listing may omit `tables` or `schemas` and still carry a `next_page_token`: the listing goes on
# to the next page. Both Unity implementations.

# Keep the server's log messages off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX.port")

# The first page of the table listing of catalog `empty_tables_page`, and of the schema listing of catalog
# `empty_schemas_page`, is `{"next_page_token": "p2"}`; the page `p2` holds the schema `s` or its table `t`.
python3 -c "
import json
from urllib.parse import urlsplit, parse_qs
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

PREFIX = '/api/2.1/unity-catalog'
table = {'name': 't', 'data_source_format': 'DELTA', 'storage_location': 's3://bucket/t'}

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        params = parse_qs(url.query)
        catalog = params.get('catalog_name', [''])[0]
        first_page = 'page_token' not in params
        body, code = {'error_code': 'NOT_FOUND', 'message': 'not found'}, 404
        if url.path == PREFIX + '/schemas':
            if catalog == 'empty_schemas_page' and first_page:
                body, code = {'next_page_token': 'p2'}, 200
            else:
                body, code = {'schemas': [{'name': 's', 'catalog_name': catalog, 'full_name': catalog + '.s'}]}, 200
        elif url.path == PREFIX + '/tables':
            if catalog == 'empty_tables_page' and first_page:
                body, code = {'next_page_token': 'p2'}, 200
            else:
                body, code = {'tables': [table]}, 200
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
        for wh in empty_tables_page empty_schemas_page; do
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
    for wh in empty_tables_page empty_schemas_page; do
        ${CLICKHOUSE_CLIENT} --allow_database_unity_catalog=1 --query "
            CREATE DATABASE ${DB}_${wh}_${v2} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/api/2.1/unity-catalog')
            SETTINGS catalog_type = 'unity', warehouse = '${wh}', use_unity_catalog_v2 = ${v2}, vended_credentials = 0"
        echo "${wh}:"
        ${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}_${wh}_${v2}"
    done
done
