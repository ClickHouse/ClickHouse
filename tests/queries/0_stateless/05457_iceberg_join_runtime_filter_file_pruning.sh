#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_DATABASE}_rf_pruning"
rm -rf "${ROOT}"
trap 'rm -rf "${ROOT}"' EXIT

# 16 data files, file i holding k = i * 100 .. i * 100 + 99, so a key of the join runtime filter
# falls into the bounds of one file only. `nk` is NULL in two files, which min/max pruning never skips.
# Background Iceberg compaction would rewrite the files.
inserts=""
for i in $(seq 0 15); do
    inserts="${inserts}
INSERT INTO fact SELECT number + $((i * 100)) AS k, if(k IN (10, 710), NULL, k), k, toInt32(k) FROM numbers(100);"
done

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --max_insert_threads=1 --query "
CREATE TABLE fact (k Int64, nk Nullable(Int64), v Int64, k32 Int32) ENGINE = IcebergLocal('${ROOT}/fact/', 'Parquet')
SETTINGS allow_experimental_iceberg_compaction = 0;
${inserts}
CREATE TABLE dim (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dim VALUES (705), (710);
CREATE TABLE dim64 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dim64 VALUES (5);
CREATE TABLE dim_u8 (k UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO dim_u8 VALUES (1);
" < /dev/null

# Every setting that decides whether the probe side gets a runtime filter, or which side is probed, is pinned.
SETTINGS="enable_join_runtime_filters = 1, join_algorithm = 'hash', enable_join_runtime_filters_index_analysis = 1, use_iceberg_partition_pruning = 1,
    join_runtime_filter_min_probe_rows = 0, query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0,
    use_hash_table_stats_for_join_reordering = 0, enable_parallel_replicas = 0, use_iceberg_metadata_files_cache = 0"

# Adds the query with the pruning on and off: both must return the same rows. Every query runs in one client call.
queries=""
comments=""
headers=()
probe() { # probe <header> <tag> <query> [<extra settings>] [<max_threads>]
    local extra="${4:+, $4}, max_threads = ${5:-1}"
    headers+=("$1")
    queries+="
        $3 SETTINGS ${SETTINGS}${extra}, use_join_runtime_filters_for_iceberg_pruning = 1, log_comment = '${CLICKHOUSE_DATABASE}_$2_on';
        $3 SETTINGS ${SETTINGS}${extra}, use_join_runtime_filters_for_iceberg_pruning = 0, log_comment = '${CLICKHOUSE_DATABASE}_$2_off';"
    comments+="${comments:+, }'${CLICKHOUSE_DATABASE}_$2_on', '${CLICKHOUSE_DATABASE}_$2_off'"
}

probe '--- A an exact set of keys ---' a "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k = d.k"
probe '--- A2 the same through the iterator wrapper of a static filter ---' a2 "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k = d.k WHERE f.v >= 0"
probe '--- A4 the same with 4 threads ---' a4 "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k = d.k" "" 4
probe '--- B the [min, max] range when the exact set is too large ---' b "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k = d.k" "join_runtime_filter_exact_values_limit = 1"
probe '--- C a key under two casts prunes nothing ---' c "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim64 AS d ON CAST(f.k AS UInt8) = d.k"
probe '--- D a Nullable key ---' d "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.nk = d.k"
probe '--- E a key under one cast ---' e "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k32 = d.k"
probe '--- H LEFT ANTI prunes nothing ---' h "SELECT count() FROM fact AS f LEFT ANTI JOIN dim AS d ON f.k = d.k"
probe '--- F a key cast to Bool, compared with a UInt8 key ---' f "SELECT count(), sum(v) FROM fact AS f INNER JOIN dim_u8 AS d ON CAST(f.k32 AS Bool) = d.k"

# Each query returns one row.
mapfile -t rows < <(${CLICKHOUSE_CLIENT} --query "${queries}")

# The number of data files each query pruned, in the order of the queries; for A4, which runs with 4 threads, whether it
# pruned any.
mapfile -t pruned < <(${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', ''),
        if(log_comment IN ('${CLICKHOUSE_DATABASE}_a4_on', '${CLICKHOUSE_DATABASE}_a4_off'),
            toUInt64(ProfileEvents['IcebergRuntimeFilterPrunedFiles'] > 0), ProfileEvents['IcebergRuntimeFilterPrunedFiles'])
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN (${comments})
    ORDER BY indexOf([${comments}], log_comment)
    SETTINGS enable_parallel_replicas = 0")

for i in "${!headers[@]}"; do
    echo "${headers[i]}"
    printf '%s\n' "${rows[@]:2*i:2}" "${pruned[@]:2*i:2}"
done

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS fact SYNC;
    DROP TABLE IF EXISTS dim SYNC;
    DROP TABLE IF EXISTS dim64 SYNC;
    DROP TABLE IF EXISTS dim_u8 SYNC;"
