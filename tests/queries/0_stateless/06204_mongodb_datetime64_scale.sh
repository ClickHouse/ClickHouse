#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MongoDB table function is not built in the Fast test build

# A BSON datetime is in milliseconds and has to be rescaled to the precision of a `DateTime64` column.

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

for scale in 0 3 6 9; do
    $CLICKHOUSE_LOCAL -q "
        SELECT dt, a FROM mongodb('127.0.0.1:$PORT', 'db', 'dates_ms', '', '',
            'dt DateTime64($scale, ''UTC''), a Array(DateTime64($scale, ''UTC''))')"
done
