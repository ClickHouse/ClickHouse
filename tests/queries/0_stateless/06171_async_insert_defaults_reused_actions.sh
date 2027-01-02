#!/usr/bin/env bash
# The async inserts of one flush that omit the same columns share one build of the defaults, and an insert whose default throws fails alone.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (run UInt8, id UInt64, a UInt64 DEFAULT id * 2, c UInt64 DEFAULT intDiv(100, id), ts DateTime64(9) DEFAULT now64(9)) ENGINE = MergeTree ORDER BY id"

url="${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0&async_insert_deduplicate=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_max_ms=600000&async_insert_max_query_number=1000&async_insert_max_data_size=100000000&query=INSERT+INTO+t+FORMAT+JSONEachRow"

for row in '{"run":1,"id":5}' '{"run":1,"id":0}' '{"run":1,"id":7}' '{"run":2,"id":8,"a":80}' '{"run":2,"id":9,"a":90}' '{"run":3,"id":0}' '{"run":3,"id":10}' '{"run":3,"id":11}'
do
    ${CLICKHOUSE_CURL} -sS "$url" --data-binary "$row"
done

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE t"
$CLICKHOUSE_CLIENT -q "SELECT run, count(), uniqExact(ts) FROM t GROUP BY run ORDER BY run"
$CLICKHOUSE_CLIENT -q "SELECT id, a, c FROM t ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"
$CLICKHOUSE_CLIENT -q "DROP TABLE t"
