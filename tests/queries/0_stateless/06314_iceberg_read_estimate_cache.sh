#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# `use_iceberg_read_estimate_cache` keeps the estimate of an Iceberg read between queries. Each case prints the rows that
# join reordering estimates, then whether its query found the estimate in the cache and whether it missed it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The join order, the labels and the estimate depend on these; most are randomized.
PINS="--query_plan_optimize_join_order_randomize=0 --query_plan_optimize_join_order_limit=10
    --query_plan_optimize_join_order_algorithm=greedy --query_plan_join_swap_table=auto
    --use_hash_table_stats_for_join_reordering=0 --collect_hash_table_stats_during_joins=0
    --enable_join_runtime_filters=0 --enable_parallel_replicas=0 --enable_join_transitive_predicates=0
    --query_plan_propagate_predicate_across_join=0 --use_statistics=1 --materialize_statistics_on_insert=1
    --explain_query_plan_default=legacy --max_insert_threads=1 --max_threads=1 --max_block_size=1000000
    --allow_insert_into_iceberg=1 --use_datalake_metadata_statistics=1 --use_iceberg_read_estimate_cache=1
    --use_iceberg_partition_pruning=1 --use_iceberg_manifest_list_partition_pruning=1 --use_iceberg_table_statistics_ndv=1
    --optimize_move_to_prewhere=0"

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

# Prints the `Join:` and `ResultRows:` lines of the logical plan of a query run with its own query id.
# Usage: labels <case> <query> [client flags].
labels()
{
    local case="$1"
    local query="$2"
    shift 2
    ${CLICKHOUSE_CLIENT} ${PINS} "$@" --query_id="${CLICKHOUSE_DATABASE}_${case}" --query "
        SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1 ${query})
        WHERE explain LIKE '%Join: %' OR explain LIKE '%ResultRows: %'"
}

# Runs a query with its own query id. Usage: run <case> <query> [client flags].
run()
{
    local case="$1"
    local query="$2"
    shift 2
    ${CLICKHOUSE_CLIENT} ${PINS} "$@" --query_id="${CLICKHOUSE_DATABASE}_${case}" --query "${query} FORMAT Null"
}

${CLICKHOUSE_CLIENT} ${PINS} --query "
    CREATE TABLE ice (k Int32, v Int64) ENGINE = IcebergLocal('${LAKE}/ice');
    INSERT INTO ice SELECT number % 100, number FROM numbers(1000);
    INSERT INTO ice SELECT number % 100, number + 1000 FROM numbers(1000);
    CREATE TABLE mt (k Int32, x Int64) ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 8192, auto_statistics_types = 'uniq';
    INSERT INTO mt SELECT number, number FROM numbers(100);
"
FIRST_ID=$(${CLICKHOUSE_CLIENT} --query "
    SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'ice' AND parent_id NOT IN
        (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'ice')")

Q="SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.v < 500"

echo '--- t01: the first query computes the estimate, t02 finds it, t03 does not use the cache'
labels t01 "${Q}"
labels t02 "${Q}"
labels t03 "${Q}" --use_iceberg_read_estimate_cache=0

echo '--- t04: another constant'
run t04 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.v < 400"
echo '--- t05: a set built from a subquery'
run t05 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.k IN (SELECT k FROM mt WHERE x < 5)"
echo '--- t06: another setting that changes the pruning'
run t06 "${Q}" --use_iceberg_partition_pruning=0

echo '--- t07: a new snapshot'
${CLICKHOUSE_CLIENT} ${PINS} --query "INSERT INTO ice SELECT number % 100, number FROM numbers(100)"
labels t07 "${Q}"
echo '--- t08: the first snapshot'
labels t08 "${Q}" --iceberg_snapshot_id="${FIRST_ID}"

echo '--- t09: a renamed column'
${CLICKHOUSE_CLIENT} ${PINS} --query "ALTER TABLE ice RENAME COLUMN v TO w"
run t09 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.w < 500"

echo '--- t10, t11: index hints'
run t10 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE indexHint(a.k = 1)"
run t11 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE indexHint(a.k = 2)"

echo '--- t12, t13, t14: the same filter with another column read, then the first query again'
run t12 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.k < 50"
run t13 "SELECT count(), max(a.w) FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.k < 50"
run t14 "SELECT count() FROM ice AS a JOIN mt AS m ON a.k = m.k WHERE a.k < 50"

echo '--- hits, misses'
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(query_id, currentDatabase() || '_', ''),
        ProfileEvents['IcebergReadEstimateCacheHits'] > 0, ProfileEvents['IcebergReadEstimateCacheMisses'] > 0
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND startsWith(query_id, currentDatabase() || '_t')
    ORDER BY query_id"

echo '--- the cache size is changeable without a restart'
${CLICKHOUSE_CLIENT} --query "SELECT name, changeable_without_restart FROM system.server_settings WHERE name = 'iceberg_read_estimate_cache_size'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ice; DROP TABLE mt;"
rm -rf "${LAKE}"
