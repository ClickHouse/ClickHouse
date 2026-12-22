#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MongoDB table function is not built in the Fast test build

# `LIMIT` is pushed down into the MongoDB `find` only when it limits the read rows: with aggregate functions,
# window functions, `DISTINCT` or `HAVING` it limits their result, so the whole collection has to be read.
# The fake server of helpers/fake_mongodb_server.py logs every `find` it receives.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"

python3 "$CUR_DIR"/helpers/fake_mongodb_server.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/log" &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK_DIR"' EXIT
for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
PORT=$(head -n1 "$WORK_DIR/ports")

TABLE="mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32, s String')"

for query in \
    "SELECT x FROM $TABLE ORDER BY x LIMIT 2" \
    "SELECT x FROM $TABLE ORDER BY x LIMIT 2 OFFSET 1" \
    "SELECT count() FROM $TABLE LIMIT 1" \
    "SELECT sum(x) FROM $TABLE LIMIT 2" \
    "SELECT count() FROM $TABLE GROUP BY () LIMIT 1" \
    "SELECT x, count() OVER () FROM $TABLE ORDER BY x LIMIT 1" \
    "SELECT DISTINCT x FROM $TABLE ORDER BY x LIMIT 2" \
    "SELECT x FROM $TABLE HAVING x > 7 ORDER BY x LIMIT 1 SETTINGS mongodb_throw_on_unsupported_query = 0"
do
    : > "$WORK_DIR/log"
    $CLICKHOUSE_CLIENT -q "$query" | tr '\n' ' '
    grep '"find"' "$WORK_DIR/log" | grep -o '"limit": {[^}]*}' || echo 'no limit'
done
