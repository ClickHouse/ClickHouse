#!/usr/bin/env bash
# Tags: no-parallel-replicas, no-random-detach
# no-random-detach: the background streaming query reads the table while the reattachment before another query has it detached.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t_window_aggregation_idle (ts DateTime('UTC'), p UInt8, x UInt64)
    ENGINE = MergeTree PARTITION BY p ORDER BY tuple()
    SETTINGS $STREAMING_TABLE_SETTINGS"

# One row of the first window in each of 16 partitions.
$CLICKHOUSE_CLIENT -q "INSERT INTO t_window_aggregation_idle SELECT toDateTime('1970-01-01 00:00:10', 'UTC'), number, 1 FROM numbers(16)"

# Only partition 0 gets later rows, so the other partitions go idle and the watermark moves without them.
# The first window still has the rows that were read from them. The inserts repeat until the query has returned it.
$STREAMING_CLIENT -q "
    SELECT windowStart(), count(), sum(x)
    FROM t_window_aggregation_idle STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 100 MILLISECOND TUMBLE INTERVAL 1 MINUTE
    LIMIT 1
    SETTINGS max_threads = 4" &
pid=$!
while kill -0 "$pid" 2>/dev/null
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO t_window_aggregation_idle VALUES ('1970-01-01 00:02:00', 0, 0)"
done
wait "$pid"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_window_aggregation_idle"
