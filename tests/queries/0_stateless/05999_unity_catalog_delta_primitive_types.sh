#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# An open-source Unity catalog reports a simple column type as a bare quoted Delta type name,
# such as `"short"`, where Databricks reports a JSON object. Every name maps to one ClickHouse
# type. Expected behaviour: the Delta Lake protocol primitive-type table linked in
# src/Storages/ObjectStorage/DataLakes/DeltaLake/DeltaSchemaJSON.cpp,
# https://github.com/delta-io/delta/blob/master/PROTOCOL.md#primitive-types -- `short` is a
# 16-bit, `byte` an 8-bit signed integer, `float` is single precision, `date` is a date without a
# time zone, `timestamp` and `timestamp_ntz` have microsecond precision, `decimal(p,s)` keeps its
# precision and scale. `varchar(n)` and `char(n)` are SQL-level length annotations of `string`.

# The catalog logs every table it processes; keep that off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.XXXXXX")
mkfifo "${WORK_DIR}/port"

# The mock table is CSV, so it is unreadable and no table storage is ever built: the schema the
# catalog parsed from `type_json` is all that is published, and `SHOW CREATE TABLE` prints it.
python3 -c "
import json
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

delta_types = [('c01_short', 'short'), ('c02_byte', 'byte'), ('c03_float', 'float'),
               ('c04_boolean', 'boolean'), ('c05_date', 'date'), ('c06_timestamp', 'timestamp'),
               ('c07_timestamp_ntz', 'timestamp_ntz'), ('c08_decimal', 'decimal(10,2)'),
               ('c09_varchar', 'varchar(10)'), ('c10_char', 'char(3)')]
table = json.dumps({
    'name': 't', 'table_type': 'EXTERNAL', 'data_source_format': 'CSV',
    'storage_location': 's3://bucket/t',
    'columns': [{'name': name, 'nullable': False, 'type_json': json.dumps(delta_type)}
                for name, delta_type in delta_types]}).encode()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body, code = b'{}', 404
        if self.path.split('?')[0] == '/api/2.1/unity-catalog/tables/wh.s.t':
            body, code = table, 200
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
" > "${WORK_DIR}/port" &
HTTP_PID=$!

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    for v2 in 1 0; do
        ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_unity_v${v2}" 2>/dev/null
    done
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

# The mock binds its port before it prints it, so reading the pipe needs no polling.
read -r HTTP_PORT < "${WORK_DIR}/port"
[ -n "$HTTP_PORT" ] || { echo 'the mock catalog did not start'; exit 1; }

# Both Unity implementations strip the quotes themselves and then share this mapping, so both
# must publish it: the default `use_unity_catalog_v2 = 1` reaches it from UnityV2Catalog.cpp,
# `= 0` from UnityCatalog.cpp. The default is listed first.
for v2 in 1 0; do
    DB="${CLICKHOUSE_DATABASE}_unity_v${v2}"
    ${CLICKHOUSE_CLIENT} --allow_database_unity_catalog=1 --query "
        CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/api/2.1/unity-catalog')
        SETTINGS catalog_type = 'unity', warehouse = 'wh', use_unity_catalog_v2 = ${v2}"
    echo "use_unity_catalog_v2 = ${v2}"
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${DB}.\`s.t\` FORMAT TSVRaw" \
        | grep -oE '`c[0-9]+_[a-z_]+` [A-Za-z0-9]+(\([^)]*\))?' | sed 's/`//g'
done
