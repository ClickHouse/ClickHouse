#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib
set -eo pipefail

$STREAMING_CLIENT -q "
    CREATE TABLE t_large_idle_timeout (ts DateTime64(3), x UInt64)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS $STREAMING_TABLE_SETTINGS"
trap '$CLICKHOUSE_CLIENT -q "DROP TABLE t_large_idle_timeout"' EXIT
$CLICKHOUSE_CLIENT -q "INSERT INTO t_large_idle_timeout VALUES ('2020-01-01 00:00:10', 1)"

# Keep the stream open after the first row. Only the short timeout should emit an idle marker.
for interval in '100 MILLISECOND' '1000 YEAR' '9223372036854775 SECOND'
do
    $STREAMING_CLIENT -q "
        SELECT x FROM t_large_idle_timeout STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL $interval
        LIMIT 2
        SETTINGS enable_parallel_replicas = 0, max_threads = 1,
                 max_execution_time = 2, timeout_overflow_mode = 'break', send_logs_level = 'debug'" 2>&1 |
        awk -v interval="$interval" '/^1$/ { rows++ } /Source is idle/ { idle++ } END { print interval, rows+0, idle+0 }'
done
