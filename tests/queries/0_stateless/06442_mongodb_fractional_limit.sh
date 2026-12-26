#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the MongoDB table function is not built in the Fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
python3 "$CUR_DIR"/helpers/fake_mongodb_server.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/log" &
SERVER_PID=$!
cleanup()
{
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
PORT=$(head -n1 "$WORK_DIR/ports")

# Even an integer limit cannot be pushed down when the offset depends on the full row count.
for clauses in 'LIMIT 0.5' 'OFFSET 0.5' 'LIMIT 2 OFFSET 0.5' 'LIMIT 0.5 OFFSET 2'; do
    $CLICKHOUSE_CLIENT -q "
        SELECT x FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32')
        ORDER BY x $clauses FORMAT TabSeparated"
done
grep -c '"limit":' "$WORK_DIR/log" || true
