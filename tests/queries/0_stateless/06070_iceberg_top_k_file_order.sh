#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# Tag no-fasttest: needs Parquet and Iceberg (USE_AVRO)
# Tag no-parallel-replicas: asserts on `ProfileEvents` of the initial query

# `ORDER BY ... LIMIT` over an Iceberg table reads the data files of its one data manifest in the order of their
# manifest bounds of the first `ORDER BY` column, and skips the files whose bound is beyond the TopN threshold
# (`use_iceberg_top_k_file_pruning`). The results must not depend on the setting.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ICEBERG_DIR="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_06070"
rm -rf "${ICEBERG_DIR}" "${ICEBERG_DIR}_p" "${ICEBERG_DIR}_2"

QUERY_ID_PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}_$(random_str 10)"

INSERT_SETTINGS="allow_insert_into_iceberg = 1, iceberg_insert_max_rows_in_data_file = 100, max_block_size = 100,
    min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0, max_insert_threads = 1, max_threads = 1"

# One INSERT writes 8 data files of 100 rows into one manifest. The rows come in descending order of `x`, so file k
# holds `x` from 899 - 100 k down to 800 - 100 k, and the manifest lists the files worst first for `ORDER BY x ASC`.
# Files 3 and 7 hold NULLs in every 10th row.
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_06070"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_06070 (x Nullable(Int64), id Int64, s Nullable(String), f Nullable(Float64))
    ENGINE = IcebergLocal('${ICEBERG_DIR}', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t_06070
    SELECT if(intDiv(number, 100) IN (3, 7) AND number % 10 = 0, NULL, 899 - number) AS x, 899 - number AS id,
        if(isNull(x), NULL, leftPad(toString(x), 6, '0')) AS s, toFloat64(x) AS f
    FROM numbers(800) SETTINGS ${INSERT_SETTINGS}"

# An identity partition column: the value read is the partition value, so the bounds of the file are not used.
# One manifest holds the 4 files of the 4 partitions.
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS tp_06070"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE tp_06070 (p Int64, id Int64) ENGINE = IcebergLocal('${ICEBERG_DIR}_p', 'Parquet') PARTITION BY p"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO tp_06070 SELECT number % 4, number FROM numbers(400)
    SETTINGS ${INSERT_SETTINGS}, iceberg_insert_single_manifest_for_all_partitions = 1"

# Two INSERTs make two data manifests, which are read in manifest order.
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t2_06070"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t2_06070 (x Nullable(Int64), id Int64, s Nullable(String), f Nullable(Float64))
    ENGINE = IcebergLocal('${ICEBERG_DIR}_2', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t2_06070 SELECT * FROM t_06070 WHERE id >= 500 SETTINGS ${INSERT_SETTINGS}"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t2_06070 SELECT * FROM t_06070 WHERE id < 500 SETTINGS ${INSERT_SETTINGS}"

SETTINGS="use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000,
    use_top_k_dynamic_filtering_for_variable_length_types = 1, input_format_parquet_use_native_reader_v3 = 1,
    use_query_condition_cache = 0"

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

for direction in ASC DESC
do
    for nulls in FIRST LAST
    do
        for offset in 0 15
        do
            for threads in 1 16
            do
                compare "x_${direction}_${nulls}_${offset}_${threads}" \
                    "SELECT x, id FROM t_06070 ORDER BY x ${direction} NULLS ${nulls}, id LIMIT 3 OFFSET ${offset}" \
                    ", max_threads = ${threads}"
            done
        done
    done
done

for direction in ASC DESC
do
    compare "s_${direction}" "SELECT s, id FROM t_06070 ORDER BY s ${direction}, id LIMIT 3" ", max_threads = 1"
done
compare "f_ASC" "SELECT f, id FROM t_06070 ORDER BY f, id LIMIT 3" ", max_threads = 1"
compare "s_collate" "SELECT s, id FROM t_06070 ORDER BY s COLLATE 'en', id LIMIT 3" ", max_threads = 1"

compare "group_by" "SELECT x, count() FROM t_06070 GROUP BY x ORDER BY x LIMIT 3" \
    ", max_threads = 1, enable_group_by_top_k_optimization = 1"

# The query condition cache keeps the row groups a TopK read found to hold no row of the result: a skipped file has
# none, and the second run must still return the same rows.
compare "cache_1" "SELECT x, id FROM t_06070 ORDER BY x DESC LIMIT 3" \
    ", max_threads = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1"
compare "cache_2" "SELECT x, id FROM t_06070 ORDER BY x DESC LIMIT 3" \
    ", max_threads = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1"

compare "identity_partition" "SELECT p, id FROM tp_06070 ORDER BY p, id LIMIT 3" ", max_threads = 1"
compare "two_manifests" "SELECT x, id FROM t2_06070 ORDER BY x, id LIMIT 3" ", max_threads = 1"

# With one stream, the files whose bound is beyond the threshold are skipped. Without ordering, `ASC NULLS LAST`
# would skip none, as the manifest lists the files worst first.
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(query_id, '${QUERY_ID_PREFIX}_', '') AS name,
        if(name IN ('x_ASC_LAST_0_1_off', 'identity_partition', 'two_manifests', 'f_ASC', 's_collate'),
            ProfileEvents['IcebergTopKPrunedFiles'] = 0, ProfileEvents['IcebergTopKPrunedFiles'] > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND startsWith(query_id, '${QUERY_ID_PREFIX}_')
        AND name IN ('x_ASC_FIRST_0_1', 'x_ASC_LAST_0_1', 'x_DESC_FIRST_0_1', 'x_DESC_LAST_0_1', 'x_ASC_LAST_0_1_off',
            'identity_partition', 'two_manifests', 's_ASC', 's_DESC', 'f_ASC', 's_collate')
    ORDER BY 1"

# Written by Iceberg Java before 1.5, which names the file counts of the manifest list `added_data_files_count` etc.:
# one data manifest of 9 files.
for pruning in 0 1
do
    echo "old_writer_${pruning}: $(${CLICKHOUSE_LOCAL} --query "
        SELECT order_id FROM icebergLocal('${CUR_DIR}/data_iceberg/dremio/v2/multi_rowgroup_orders_with_deletes')
        ORDER BY order_id LIMIT 3 SETTINGS ${SETTINGS}, max_threads = 1, use_iceberg_top_k_file_pruning = ${pruning};
        SELECT 'pruned', value > 0 FROM system.events WHERE event = 'IcebergTopKPrunedFiles'
        SETTINGS system_events_show_zero_values = 1" | tr '\t\n' '  ' | sed 's/ $//')"
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_06070"
${CLICKHOUSE_CLIENT} --query "DROP TABLE tp_06070"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t2_06070"
rm -rf "${ICEBERG_DIR}" "${ICEBERG_DIR}_p" "${ICEBERG_DIR}_2"
