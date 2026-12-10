#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

run_case() {
    local initial_buckets=$1
    local max_buckets=$2

    ${CLICKHOUSE_CLIENT} --format=TSV -q "
        EXPLAIN ANALYZE
        SELECT count()
        FROM numbers(10) AS l
        JOIN numbers(10) AS r USING (number)
        SETTINGS
            enable_parallel_replicas = 0,
            join_algorithm = 'grace_hash',
            grace_hash_join_initial_buckets = ${initial_buckets},
            grace_hash_join_max_buckets = ${max_buckets},
            max_bytes_before_external_join = 100000000,
            max_bytes_ratio_before_external_join = 0,
            query_plan_join_swap_table = 0,
            max_threads = 1
    " 2>/dev/null | grep -oE 'buckets [0-9.]+' | head -1
}

run_case 3 3
run_case 3 5
run_case 5 3
