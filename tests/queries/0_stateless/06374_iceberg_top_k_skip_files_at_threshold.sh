#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# Tag no-fasttest: needs Parquet and Iceberg (USE_AVRO)
# Tag no-parallel-replicas: asserts on `ProfileEvents` of the initial query

# With one `ORDER BY` column, `ORDER BY ... LIMIT` over an Iceberg table also skips the data files whose manifest bound
# of the sort column equals the TopN threshold: such a file cannot hold a row that changes the result. With several
# sort columns, in a GROUP BY TopN and in a read cloned into several plan copies such files are still read.
# The results must not depend on `use_iceberg_top_k_file_pruning`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ICEBERG_DIR="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_06374"
rm -rf "${ICEBERG_DIR}"

QUERY_ID_PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}_$(random_str 10)"

INSERT_SETTINGS="allow_insert_into_iceberg = 1, iceberg_insert_max_rows_in_data_file = 100, max_block_size = 100,
    min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0, max_insert_threads = 1, max_threads = 1"

# One INSERT writes 16 data files of 100 rows into one manifest. Every file holds five rows with `k = 0` (its
# minimum), five with `k = 1000000` (its maximum) and distinct values of `k` between them. `n` is 0..99 in every
# file, and file 3 holds one NULL.
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_06374"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_06374 (k Int64, id Int64, n Nullable(Int64))
    ENGINE = IcebergLocal('${ICEBERG_DIR}', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t_06374
    SELECT multiIf(number % 100 < 5, 0, number % 100 < 10, 1000000, number + 1) AS k, number AS id,
        if(number = 307, NULL, number % 100) AS n
    FROM numbers(1600) SETTINGS ${INSERT_SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT count(DISTINCT _path) FROM t_06374"

SETTINGS="use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000,
    input_format_parquet_use_native_reader_v3 = 1, use_query_condition_cache = 0"

# Runs the query with the setting 0 and 1 and prints the result once if both are equal.
# The query of the setting 1 gets the query id `<prefix>_<name>`, the one of the setting 0 `<prefix>_<name>_off`.
function compare()
{
    local name=$1
    local query=$2
    local extra_settings=${3:-}
    local off on
    off=$(${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID_PREFIX}_${name}_off" \
        --query "${query} SETTINGS ${SETTINGS}${extra_settings}, use_iceberg_top_k_file_pruning = 0" 2>&1 | tr '\t\n' ', ' | sed 's/ $//')
    on=$(${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID_PREFIX}_${name}" \
        --query "${query} SETTINGS ${SETTINGS}${extra_settings}, use_iceberg_top_k_file_pruning = 1" 2>&1 | tr '\t\n' ', ' | sed 's/ $//')
    if [ "${on}" = "${off}" ]
    then
        echo "${name}: ${on}"
    else
        echo "${name}: ${on} differs from ${off}"
    fi
}

GROUP_BY_QUERY="SELECT k, count() FROM t_06374 GROUP BY k ORDER BY k LIMIT 1"

compare "one_asc" "SELECT k FROM t_06374 ORDER BY k LIMIT 3" ", max_threads = 1"
compare "one_desc" "SELECT k FROM t_06374 ORDER BY k DESC LIMIT 3" ", max_threads = 1"
compare "nulls_last" "SELECT n FROM t_06374 ORDER BY n LIMIT 3" ", max_threads = 1"
compare "nulls_first" "SELECT n FROM t_06374 ORDER BY n NULLS FIRST LIMIT 3" ", max_threads = 1"
compare "two_asc" "SELECT k, id FROM t_06374 ORDER BY k, id DESC LIMIT 3" ", max_threads = 1"
compare "two_desc" "SELECT k, id FROM t_06374 ORDER BY k DESC, id DESC LIMIT 3" ", max_threads = 1"
compare "group_by" "${GROUP_BY_QUERY}" ", max_threads = 1, enable_group_by_top_k_optimization = 1"

# Only results that the order determines: the tied rows a query with one sort column returns are unspecified.
queries=(
    "SELECT k FROM t_06374 ORDER BY k LIMIT 7"
    "SELECT k FROM t_06374 ORDER BY k DESC LIMIT 7"
    "SELECT k FROM t_06374 ORDER BY k LIMIT 7 OFFSET 97"
    "SELECT k FROM t_06374 WHERE id % 3 = 0 ORDER BY k LIMIT 7"
    "SELECT k FROM t_06374 WHERE id % 100 >= 5 ORDER BY k LIMIT 7"
    "SELECT countIf(k = 0), count() FROM (SELECT k, id FROM t_06374 ORDER BY k LIMIT 7)"
    "SELECT count() FROM (SELECT k FROM t_06374 ORDER BY k LIMIT 3 WITH TIES)"
    "SELECT n FROM t_06374 ORDER BY n LIMIT 30"
    "SELECT n FROM t_06374 ORDER BY n NULLS FIRST LIMIT 7"
)
i=0
for query in "${queries[@]}"
do
    for threads in 1 16
    do
        compare "battery_${i}_${threads}" "${query}" ", max_threads = ${threads}"
    done
    i=$((i + 1))
done
compare "battery_group_by_16" "${GROUP_BY_QUERY}" ", max_threads = 16, enable_group_by_top_k_optimization = 1"

# A file skipped by the iterator is never read, so the query condition cache gets no entry for it.
for run in 1 2 3
do
    compare "cache_${run}" "SELECT k FROM t_06374 ORDER BY k LIMIT 3" \
        ", max_threads = 16, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1"
done

# Without the in-memory buffer, the subquery q is read and sorted twice, and both sorts publish to one threshold.
PLAN_COPIES_QUERY="
    SELECT count(), sum(n) FROM (
        SELECT k, (SELECT count() FROM numbers(3) WHERE number >= q.k) AS n
        FROM (SELECT k FROM t_06374 ORDER BY k LIMIT 3) AS q)
    SETTINGS ${SETTINGS}, max_threads = 1, query_plan_optimize_lazy_materialization = 0, use_iceberg_top_k_file_pruning = 1"
echo "plan_copies: $(${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID_PREFIX}_plan_copies" \
    --query "${PLAN_COPIES_QUERY}, correlated_subqueries_use_in_memory_buffer = 0" | tr '\t' ' ')"
echo "plan_copies_buffered: $(${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID_PREFIX}_plan_copies_buffered" \
    --query "${PLAN_COPIES_QUERY}, correlated_subqueries_use_in_memory_buffer = 1" | tr '\t' ' ')"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(query_id, '${QUERY_ID_PREFIX}_', '') AS name,
        if(name IN ('two_asc', 'two_desc', 'group_by', 'one_asc_off', 'plan_copies'),
            ProfileEvents['IcebergTopKPrunedFiles'] = 0, ProfileEvents['IcebergTopKPrunedFiles'] > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND startsWith(query_id, '${QUERY_ID_PREFIX}_')
        AND name IN ('one_asc', 'one_desc', 'nulls_last', 'nulls_first', 'plan_copies_buffered',
            'two_asc', 'two_desc', 'group_by', 'one_asc_off', 'plan_copies')
    ORDER BY 1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_06374"
rm -rf "${ICEBERG_DIR}"
