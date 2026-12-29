#!/usr/bin/env bash
# Tags: no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t_streaming_progress_total (x UInt64)
    ENGINE = MergeTree ORDER BY x
    SETTINGS $STREAMING_TABLE_SETTINGS"

$CLICKHOUSE_CLIENT -q "INSERT INTO t_streaming_progress_total SELECT number FROM numbers(30)"

# The total number of rows to read that a query reports in its progress.
function total_rows_to_read()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null \
        "${CLICKHOUSE_URL}&wait_end_of_query=1&enable_streaming_queries=1&use_skip_indexes_on_data_read=0&force_primary_key_reverse_order=0" -d "$1" \
        | grep -i '^X-ClickHouse-Summary' | grep -o '"total_rows_to_read":"[0-9]*"'
}

# A stream that never ends has no total.
total_rows_to_read "SELECT x FROM t_streaming_progress_total STREAM LIMIT 10 FORMAT Null"

# Another read in the same query does not bring a total back.
total_rows_to_read "SELECT x FROM t_streaming_progress_total STREAM LIMIT 10 UNION ALL SELECT x FROM t_streaming_progress_total FORMAT Null"

# A bounded stream reports the rows it is going to read.
total_rows_to_read "SELECT x FROM t_streaming_progress_total STREAM BOUNDED FORMAT Null"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_streaming_progress_total"
