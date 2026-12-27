#!/usr/bin/env bash
# Tags: no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t_window_aggregation_late_rows (ts DateTime('UTC'), x UInt64)
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS $STREAMING_TABLE_SETTINGS"

# The second row closes the window of the first one.
$CLICKHOUSE_CLIENT -q "INSERT INTO t_window_aggregation_late_rows VALUES ('2020-01-01 00:00:10', 1), ('2020-01-01 00:02:10', 2)"

read -r fifo pid < <(spawn $STREAMING_CLIENT -q "
    SELECT windowStart(), count(), sum(x)
    FROM t_window_aggregation_late_rows STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE")

# The query has returned the first window, so a row of that window that comes now is late.
read_until "$fifo" "2020-01-01 00:00:00"

# A late row is dropped: the first window is not returned again. A row behind the watermark in a window
# that is still open is counted. The last row closes that window.
$CLICKHOUSE_CLIENT -q "INSERT INTO t_window_aggregation_late_rows VALUES ('2020-01-01 00:00:20', 3), ('2020-01-01 00:02:05', 4), ('2030-01-01 00:00:00', 0)"
read_until "$fifo" "2020-01-01 00:02:00"

cleanup "$fifo" "$pid"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_window_aggregation_late_rows"
