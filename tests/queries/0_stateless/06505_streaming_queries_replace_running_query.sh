#!/usr/bin/env bash
# Tags: no-parallel-replicas
# A `STREAM` query that waits for new rows is replaced by a query with the same id.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CURDIR"/streaming.lib

query_id="${CLICKHOUSE_DATABASE}_stream_replace"

$STREAMING_CLIENT -q "CREATE TABLE t_stream_replace_source (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS $STREAMING_TABLE_SETTINGS"
$STREAMING_CLIENT -q "CREATE TABLE t_stream_replace_target (k UInt64) ENGINE = Null"
$STREAMING_CLIENT -q "INSERT INTO t_stream_replace_source VALUES (1)"

# The stream reads the row and waits for new rows. It has no read limits.
read -r fifo pid < <(spawn $STREAMING_CLIENT --query_id "$query_id" -q "
    INSERT INTO t_stream_replace_target SELECT k FROM t_stream_replace_source STREAM
    SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0, max_rows_to_read_leaf = 0, max_bytes_to_read_leaf = 0")

while [[ 1 -ne $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND read_rows >= 1") ]]
do
    sleep 0.1
done

$CLICKHOUSE_CLIENT --query_id "$query_id" --replace_running_query 1 --replace_running_query_max_wait_ms 60000 -q "SELECT 42"

cleanup "$fifo" "$pid" > /dev/null

$STREAMING_CLIENT -q "DROP TABLE t_stream_replace_source"
$STREAMING_CLIENT -q "DROP TABLE t_stream_replace_target"
