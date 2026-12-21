#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the MongoDB table function is not built in the Fast test build.

# A BSON date is milliseconds since the epoch, and it is converted to the precision of a DateTime64 column.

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
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
PORT=$(head -n1 "$WORK_DIR/ports")

for scale in 0 1 3 6 9; do
    $CLICKHOUSE_CLIENT -q "
        SELECT toTypeName(x), x, n, a, nested
        FROM mongodb('127.0.0.1:${PORT}', 'db', 'dates', '', '', '
            x DateTime64(${scale}, ''UTC''), n Nullable(DateTime64(${scale}, ''UTC'')),
            a Array(Nullable(DateTime64(${scale}, ''UTC''))), nested Array(Array(DateTime64(${scale}, ''UTC'')))')"
done

$CLICKHOUSE_CLIENT -q "SELECT far FROM mongodb('127.0.0.1:${PORT}', 'db', 'dates', '', '', 'far DateTime64(6, ''UTC'')')"
$CLICKHOUSE_CLIENT -q "SELECT far FROM mongodb('127.0.0.1:${PORT}', 'db', 'dates', '', '', 'far DateTime64(9, ''UTC'')')" 2>&1 \
    | grep -o -m1 VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
