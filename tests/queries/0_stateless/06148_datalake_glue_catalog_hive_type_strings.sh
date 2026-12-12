#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

# An AWS Glue catalog reports the schema of a table that is not an Iceberg table as Hive type
# strings, and `DataLake::getType` (src/Databases/DataLake/Common.cpp, the expected behaviour
# source) maps them to ClickHouse types: `array<T>` and the Iceberg spelling `list<T>` -- the
# comment at Common.cpp:94-95 names both -- become `Array(T)`, `map<K,V>` becomes `Map(K, V)` and
# `struct<f:T,...>` a `Tuple` with named elements. What this test adds is the rejections:
# - a string that opens a nesting but does not close it with `>` is not a nested type at all, so it
#   falls through to the primitive lookup, which does not know it: BAD_ARGUMENTS;
# - a `map<>` whose argument count is not two, and a `struct<>` field without the `:` that
#   separates the field name from its type: DATALAKE_DATABASE_ERROR (Common.cpp:108 and 125).
# `SHOW CREATE TABLE` prints the mapped schema and reads no table data, so a mock Glue endpoint
# (GlueCatalog.cpp:195-198 applies `endpointOverride`) is the whole fixture.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_glue"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# The mock answers the AWS Glue actions that the catalog calls. The name of the requested table
# selects the Hive type strings of its columns, so one mock serves every case.
python3 -u -c "
import json, sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

TYPES = {
    'types': ['array<int>', 'list<string>', 'map<string,int>', 'struct<x:int,y:string>'],
    'primitive': ['int'],
    'unclosed_array': ['array<int'],
    'unclosed_map': ['map<int,int'],
    'unclosed_struct': ['struct<a:int'],
    'map_one_argument': ['map<int>'],
    'map_three_arguments': ['map<int,int,int>'],
    'struct_without_colon': ['struct<abc>'],
}

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers.get('Content-Length') or 0)) or b'{}')
        action = self.headers.get('X-Amz-Target', '').split('.')[-1]
        name = request.get('Name', '')
        columns = [{'Name': 'c%d' % i, 'Type': t} for i, t in enumerate(TYPES.get(name, []))]
        if action == 'GetTable':
            # No 'table_type' parameter, so this is not an Iceberg table and the Glue types are
            # the schema. The location only names an object storage, it is never read.
            body = {'Table': {'Name': name, 'DatabaseName': 'ns', 'Parameters': {},
                              'StorageDescriptor': {'Columns': columns, 'Location': 's3://bucket/' + name + '/'}}}
        elif action == 'GetTables':
            body = {'TableList': []}
        elif action == 'GetDatabases':
            body = {'DatabaseList': [{'Name': 'ns'}]}
        else:
            body = {'Database': {'Name': 'ns'}}
        reply = json.dumps(body).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/x-amz-json-1.1')
        self.send_header('Content-Length', str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)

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

${CLICKHOUSE_CLIENT} --allow_database_glue_catalog=1 --query "
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}')
    SETTINGS catalog_type = 'glue', region = 'us-east-1', aws_access_key_id = 'key',
             aws_secret_access_key = 'secret'"

# One client call per case, because a malformed type string makes `SHOW CREATE TABLE` throw.
# Printed is either `<column> <mapped type>` for every column, or the name of the error code.
schema_of() {
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${DB}.\`ns.$1\` FORMAT TSVRaw" 2>&1 |
        sed -nE -e 's/^    `([^`]+)` (.*[^,]),?$/\1 \2/p' -e 's/^.*\(([A-Z_]+)\)$/\1/p'
}

for table in types primitive unclosed_array unclosed_map map_one_argument \
             map_three_arguments unclosed_struct struct_without_colon
do
    echo "-- ${table}"
    schema_of "${table}"
done
