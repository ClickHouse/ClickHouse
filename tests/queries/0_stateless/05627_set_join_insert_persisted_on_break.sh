#!/usr/bin/env bash
# An INSERT into a persistent Set or Join table broken off by `timeout_overflow_mode = 'break'` succeeds,
# so the rows it made visible must survive DETACH/ATTACH.
# The source never ends, so the INSERT is always broken off.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The limit counts from the start of the query, so a slow server can reach it before the first block is inserted.
# Then the same INSERT is repeated with a larger limit.
function check()
{
    local name=$1 table=$2 columns=$3 count_query=$4 before after
    for max_execution_time in 1 10 60; do
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO $table SELECT $columns FROM system.numbers WHERE sleepEachRow(0.001) = 0
            SETTINGS max_block_size = 100, max_threads = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1,
                max_execution_time = $max_execution_time, timeout_overflow_mode = 'break', max_rows_to_read = 0, max_bytes_to_read = 0"
        before=$($CLICKHOUSE_CLIENT -q "$count_query")
        [ "$before" -gt 0 ] && break
    done
    $CLICKHOUSE_CLIENT -q "DETACH TABLE $table; ATTACH TABLE $table"
    after=$($CLICKHOUSE_CLIENT -q "$count_query")
    $CLICKHOUSE_CLIENT -q "SELECT '$name', $before > 0, $before = $after"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS s_05627;
    DROP TABLE IF EXISTS j_05627;
    CREATE TABLE s_05627 (x UInt64) ENGINE = Set;
    CREATE TABLE j_05627 (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
"

check set s_05627 "number" "SELECT count() FROM numbers(1000000) WHERE number IN s_05627"
check join j_05627 "number, number" "SELECT count() FROM j_05627"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE s_05627;
    DROP TABLE j_05627;
"
