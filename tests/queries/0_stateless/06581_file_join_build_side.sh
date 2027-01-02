#!/usr/bin/env bash
# Tags: no-fasttest
# `Parquet` is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
prefix=$CLICKHOUSE_TEST_UNIQUE_NAME
trap 'rm -f "${prefix}_items.parquet" "${prefix}_suppliers.parquet" "${prefix}_nations.parquet"' EXIT

$CLICKHOUSE_LOCAL -q "
    SELECT number AS item, number AS supplier FROM numbers(10000) INTO OUTFILE '${prefix}_items.parquet' TRUNCATE FORMAT Parquet;
    SELECT number AS id, number % 5 AS nation FROM numbers(20) INTO OUTFILE '${prefix}_suppliers.parquet' TRUNCATE FORMAT Parquet;
    SELECT number AS code FROM numbers(5) INTO OUTFILE '${prefix}_nations.parquet' TRUNCATE FORMAT Parquet;"

# `SchemaCache` invalidates entries for files modified in the same second as schema inference.
touch -d '2000-01-01' "${prefix}_items.parquet" "${prefix}_suppliers.parquet" "${prefix}_nations.parquet"

$CLICKHOUSE_LOCAL -q "
    SET query_plan_optimize_join_order_algorithm = 'dpsub', query_plan_optimize_join_order_limit = 10,
        query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto',
        use_cache_for_count_from_files = 1, use_hash_table_stats_for_join_reordering = 0, enable_join_runtime_filters = 0,
        join_algorithm = 'hash', max_threads = 1, max_rows_in_join = 100, join_overflow_mode = 'throw';

    -- Only the smaller file fits on the build side.
    SELECT count(), sum(item)
    FROM file('${prefix}_suppliers.parquet', Parquet)
    INNER JOIN file('${prefix}_items.parquet', Parquet) ON id = supplier;

    -- As in TPC-H Q5, the smaller side is itself a join.
    SELECT count(), sum(item)
    FROM file('${prefix}_items.parquet', Parquet)
    INNER JOIN file('${prefix}_suppliers.parquet', Parquet) ON id = supplier
    INNER JOIN file('${prefix}_nations.parquet', Parquet) ON nation = code
    WHERE code < 2;

    -- Filtering reverses the size comparison. Only the filtered items fit.
    SELECT count(), sum(item)
    FROM file('${prefix}_suppliers.parquet', Parquet)
    INNER JOIN file('${prefix}_items.parquet', Parquet) ON id = supplier
    WHERE item < 5
    SETTINGS max_rows_in_join = 10;"
