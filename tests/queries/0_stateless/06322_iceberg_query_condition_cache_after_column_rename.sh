#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option).
# - no-parallel-replicas: see 04611_iceberg_parquet_schema_evolution_prewhere_rename.sh.
# - no-replicated-database: the replica of the other shard applies each `ALTER` again to the same table directory.
#
# A query condition cache entry of an Iceberg data file must not be reused after a schema change gives the filtered column name to another column of that file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ICEBERG_PATH="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_qcc_rename"

SETTINGS="use_query_condition_cache = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, input_format_parquet_filter_push_down = 1, use_iceberg_partition_pruning = 0"

rm -rf "${ICEBERG_PATH}"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t"

# `a` is dropped and `b` is renamed to `a`; the data files keep their paths and the table its UUID.
${CLICKHOUSE_CLIENT} --allow_experimental_insert_into_iceberg=1 --allow_insert_into_iceberg=1 --query "
    CREATE TABLE t (id Int64, a Nullable(Int64), b Nullable(Int64)) ENGINE = IcebergLocal('${ICEBERG_PATH}', 'Parquet');
    INSERT INTO t VALUES (1, NULL, 10);
    INSERT INTO t VALUES (2, 5, NULL);
"
${CLICKHOUSE_CLIENT} --query "SELECT id, a FROM t WHERE a IS NOT NULL ORDER BY id SETTINGS ${SETTINGS}"
${CLICKHOUSE_CLIENT} --allow_experimental_insert_into_iceberg=1 --allow_insert_into_iceberg=1 --query "
    ALTER TABLE t DROP COLUMN a;
    ALTER TABLE t RENAME COLUMN b TO a;
"
${CLICKHOUSE_CLIENT} --query "SELECT id, a FROM t WHERE a IS NOT NULL ORDER BY id SETTINGS ${SETTINGS}"
# The cache is still used after the schema change. A concurrent test can clear the whole cache between two queries,
# so a missed hit is retried.
for attempt in 1 2 3 4 5; do
    QUERY_ID="${CLICKHOUSE_DATABASE}_qcc_rename_again_${attempt}_${RANDOM}"
    result=$(${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}" --query "SELECT id, a FROM t WHERE a IS NOT NULL ORDER BY id SETTINGS ${SETTINGS}")
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    hit=$(${CLICKHOUSE_CLIENT} --query "
        SELECT ProfileEvents['QueryConditionCacheHits'] > 0 FROM system.query_log
        WHERE current_database = currentDatabase() AND query_id = '${QUERY_ID}' AND type = 'QueryFinish'
    ")
    [ "${hit}" = 1 ] && break
done
echo "${result}"
echo "${hit}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
rm -rf "${ICEBERG_PATH}"
