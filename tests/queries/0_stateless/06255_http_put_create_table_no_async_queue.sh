#!/usr/bin/env bash

# A server without the asynchronous insert queue (`async_insert_threads = 0`) runs an upload with `async_insert = 1`
# synchronously. An upload over the quota must not create the table and must not get a deferred 100 Continue.
# The CI server has the queue, so the test starts its own server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_no_async_queue"
rm -rf "$work"
mkdir -p "$work/cwd" "$work/data"
# The server writes `access/` and `preprocessed_configs/` into its working directory.
binary=$(realpath "$(command -v "$CLICKHOUSE_BINARY")")
# Port 0: the kernel picks free ports, so parallel copies cannot clash; the log names the HTTP port.
(cd "$work/cwd" && exec "$binary" server -- --path "$work/data/" --listen_host 127.0.0.1 \
    --http_port 0 --tcp_port 0 --mysql_port 0 --postgresql_port 0 --async_insert_threads 0) > "$work/server.log" 2>&1 &
pid=$!
trap 'kill $pid; wait $pid; rm -rf "$work"' EXIT

for _ in {1..600}; do
    port=$(grep -m1 -oE 'Listening for http://127.0.0.1:[0-9]+' "$work/server.log" | grep -oE '[0-9]+$')
    [ -n "$port" ] && ${CLICKHOUSE_CURL} -sSf "http://127.0.0.1:${port}/ping" > /dev/null 2>&1 && ready=1 && break
    sleep 0.1
done
[ -n "$ready" ] || { cat "$work/server.log" >&2; exit 1; }
url="http://127.0.0.1:${port}"

function query() { ${CLICKHOUSE_CURL} -sS "${url}/" --data-binary "$1"; }

# Prints the table, the HTTP status and the X-ClickHouse-Exception-Code header of an upload.
function put()
{
    local code exception_code
    code=$(printf '1,2\n' | ${CLICKHOUSE_CURL} -sS -o /dev/null -D "$work/headers" -w '%{http_code}' -X PUT --data-binary @- \
        "${url}/db/$1.CSV?http_put_create_table_with_inferred_schema_if_not_exists=1&user=u&$2")
    exception_code=$(grep -i '^X-ClickHouse-Exception-Code:' "$work/headers" | sed 's/\r$//' | awk '{print $2}')
    echo "$1 ${code}${exception_code:+ $exception_code}"
}

query "SELECT value FROM system.server_settings WHERE name = 'async_insert_threads'"
query "CREATE DATABASE db"
query "CREATE USER u"
query "GRANT CREATE TABLE, INSERT ON db.* TO u"
query "GRANT TABLE ENGINE ON * TO u"
query "CREATE QUOTA q FOR INTERVAL 100 year MAX queries = 1 TO u"

echo "-- the first upload uses up the quota"
put first "async_insert=1&wait_for_async_insert=1"
echo "-- uploads over the quota do not create a table"
put refused_async "async_insert=1&wait_for_async_insert=1"
put refused_sync "async_insert=0"
echo "-- a deferred 100 Continue is not sent before the refusal"
python3 - "$port" <<'EOF'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=60)
s.sendall(b"PUT /db/refused_continue.CSV?http_put_create_table_with_inferred_schema_if_not_exists=1&user=u&async_insert=1 HTTP/1.1\r\n"
          b"Host: localhost\r\nConnection: close\r\nExpect: 100-continue\r\nX-ClickHouse-100-Continue: defer\r\nContent-Length: 4\r\n\r\n")
f = s.makefile("rb")
out = ["refused_continue", f.readline().split()[1].decode()]
for line in f:
    if line == b"\r\n":
        break
    name, _, value = line.decode().partition(":")
    if name.lower() == "x-clickhouse-exception-code":
        out.append(value.strip())
print(" ".join(out))
EOF
query "SELECT name, total_rows FROM system.tables WHERE database = 'db' ORDER BY name"
