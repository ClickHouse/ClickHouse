#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# All threads of a grace hash join write to one file per bucket and side, and several threads read a right file back.
# The limit on temporary data fails a write, and every thread must report `TOO_MANY_ROWS_OR_BYTES`, not its own
# `CANNOT_WRITE_AFTER_BUFFER_CANCELED` or `INVALID_STATE`. `system.errors` counts what every thread has thrown, while
# the query reports only the first exception.
function run()
{
    local name=$1 buffer_size=$2 limit=$3 query=$4
    echo "$name"
    $CLICKHOUSE_LOCAL --ignore-error --query "
        SET join_algorithm = 'grace_hash', hash_join_layout = 'parallel', max_threads = 16, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
        SET grace_hash_join_initial_buckets = 2, max_bytes_before_external_join = 1000000000, max_bytes_ratio_before_external_join = 0, max_bytes_in_join = 0;
        SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
        SET temporary_files_codec = 'NONE', temporary_files_buffer_size = $buffer_size;
        $query; $query; $query; $query; $query;
        SELECT name FROM system.errors
        WHERE name IN ('TOO_MANY_ROWS_OR_BYTES', 'CANNOT_WRITE_AFTER_BUFFER_CANCELED', 'INVALID_STATE') AND value > 0
        ORDER BY name;
    " -- --max_temporary_data_on_disk_size="$limit" 2>/dev/null
}

run "write of the right side" 65536 65536 "
    SELECT count(), sum(r.v)
    FROM numbers(10) AS l INNER JOIN (SELECT number AS k, cityHash64(number) AS v FROM numbers_mt(1000000)) AS r ON l.number = r.k"

run "write of the left side" 65536 65536 "
    SELECT count(), sum(l.v)
    FROM (SELECT number AS k, cityHash64(number) AS v FROM numbers_mt(1000000)) AS l INNER JOIN numbers(10) AS r ON l.k = r.number"

# The spilled bucket is 12.8 MB. Its first 8 MiB are flushed while it is written, the rest when the file is finished.
run "last flush of the right side" 33554432 10500000 "
    SELECT count(), sum(r.v)
    FROM numbers(10) AS l INNER JOIN (SELECT number AS k, cityHash64(number) AS v FROM numbers_mt(1600000)) AS r ON l.number = r.k"
