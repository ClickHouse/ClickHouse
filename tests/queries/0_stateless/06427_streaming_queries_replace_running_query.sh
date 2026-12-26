#!/usr/bin/env bash
# Tags: no-parallel-replicas
# A `STREAM` query that waits for new rows is replaced by a query with the same id.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

query_id="${CLICKHOUSE_DATABASE}_stream_replace"

$CLICKHOUSE_CLIENT --query "
    SET async_insert = 0;

    CREATE TABLE t_stream_replace_source (k UInt64)
    ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

    CREATE TABLE t_stream_replace_target (k UInt64) ENGINE = Null;

    INSERT INTO t_stream_replace_source VALUES (1);
"

# The stream reads the row and waits for new rows. Its size limit is not reached and it has no time limit.
$CLICKHOUSE_CLIENT --query_id "$query_id" --query "
    INSERT INTO t_stream_replace_target SELECT k FROM t_stream_replace_source STREAM
    SETTINGS enable_analyzer = 1, enable_streaming_queries = 1, max_rows_to_read = 1000, read_overflow_mode = 'break'
" > /dev/null 2>&1 &

while [[ 1 -ne $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND read_rows >= 1") ]]
do
    sleep 0.1
done

$CLICKHOUSE_CLIENT --query_id "$query_id" --replace_running_query 1 --replace_running_query_max_wait_ms 60000 --query "SELECT 42"

wait

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_stream_replace_source;
    DROP TABLE t_stream_replace_target;
"
