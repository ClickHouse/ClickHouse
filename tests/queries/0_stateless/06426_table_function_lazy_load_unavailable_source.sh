#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the `s3` and `icebergLocal` table functions

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created with `CREATE TABLE ... AS s3(...)` is reloaded from its persisted metadata while
# the source is unavailable. The structure is explicit, but the format `auto` with a key without an
# extension needs the source for format detection. The second `clickhouse local` invocation against
# the same --path takes the same path as a server at startup: the table must load lazily without
# contacting the source, its cached columns must be readable, and reading must work again once the source
# is back.
WORKING_FOLDER="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_FOLDER}"
mkdir -p "${WORKING_FOLDER}"

HTTP_PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
")

# The source answers like a bucket of S3 that holds one object of JSON lines.
cat > "${WORKING_FOLDER}/source.py" <<'PYTHON'
import sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

BODY = b'{"x":"hello"}\n'

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def do_HEAD(self):
        self.send_response(200)
        self.send_header('Content-Length', str(len(BODY)))
        self.end_headers()
    def do_GET(self):
        self.do_HEAD()
        self.wfile.write(BODY)
    def log_message(self, *args):
        pass

ThreadingHTTPServer.allow_reuse_address = True
ThreadingHTTPServer(('127.0.0.1', int(sys.argv[1])), Handler).serve_forever()
PYTHON

HTTP_PID=
start_source() {
    python3 "${WORKING_FOLDER}/source.py" "$HTTP_PORT" &
    HTTP_PID=$!
    for _ in $(seq 1 100); do
        curl -s "http://127.0.0.1:$HTTP_PORT/bucket/data" -o /dev/null 2>/dev/null && return
        sleep 0.1
    done
    echo 'the source did not start'
}

stop_source() {
    [ -n "$HTTP_PID" ] || return
    kill "$HTTP_PID" 2>/dev/null
    wait "$HTTP_PID" 2>/dev/null
    HTTP_PID=
}

trap 'stop_source; rm -rf "${WORKING_FOLDER}"' EXIT

run_local() {
    ${CLICKHOUSE_LOCAL} --path="${WORKING_FOLDER}/db" --query "$1" \
        -- --max_server_memory_usage=10G --memory_worker_use_cgroup=0
}

start_source
run_local "
    CREATE DATABASE d;
    CREATE TABLE d.t AS s3('http://127.0.0.1:$HTTP_PORT/bucket/data', NOSIGN, 'auto', 'x String');
    SELECT 'created', * FROM d.t;"

stop_source
run_local "SELECT 'loaded', engine FROM system.tables WHERE database = 'd' AND name = 't';
           SELECT 'columns', name, type FROM system.columns WHERE database = 'd' AND table = 't';"

start_source
run_local "SELECT 'recovered', * FROM d.t;"

# The lazily loaded table passes `ALTER TABLE ... EXECUTE` to the storage it stands for: the Iceberg
# maintenance commands keep working after a reload.
ICEBERG_PATH="${WORKING_FOLDER}/iceberg"
EXPIRE="ALTER TABLE d.ice EXECUTE expire_snapshots(dry_run = 1) SETTINGS allow_expire_snapshots = 1;"
run_local "
    SET allow_insert_into_iceberg = 1, iceberg_delete_data_on_drop = 0;
    CREATE TABLE d.seed (id Int64) ENGINE = IcebergLocal('${ICEBERG_PATH}', 'Parquet') SETTINGS iceberg_format_version = 2;
    INSERT INTO d.seed VALUES (1);
    CREATE TABLE d.ice AS icebergLocal('${ICEBERG_PATH}', 'Parquet', 'id Int64');
    SELECT 'iceberg created', engine FROM system.tables WHERE database = 'd' AND name = 'ice';
    ${EXPIRE}" | grep -E '^(iceberg|dry_run)'
run_local "
    SET allow_insert_into_iceberg = 1;
    SELECT 'iceberg loaded', engine FROM system.tables WHERE database = 'd' AND name = 'ice';
    ${EXPIRE}
    SELECT 'iceberg read', * FROM d.ice;" | grep -E '^(iceberg|dry_run)'
