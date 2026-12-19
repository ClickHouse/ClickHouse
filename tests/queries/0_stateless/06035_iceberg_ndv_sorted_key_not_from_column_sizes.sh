#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# The number of distinct values of an Iceberg column is not estimated from the `column_sizes` of its data files: the
# order of the rows is unknown, and a general purpose codec also compresses the runs of equal values of sorted rows.
# 100000 rows of 5000 sorted values compress with ZSTD to less than a bit per row, which estimated 2 distinct values
# and a self-join of 5000000000 rows instead of 1000000 (with the default `estimate_distinct_values_from_metadata`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="--allow_insert_into_iceberg=1 --use_statistics=1 --use_datalake_metadata_statistics=1
    --use_iceberg_table_statistics_ndv=0 --query_plan_optimize_join_order_limit=10
    --query_plan_optimize_join_order_randomize=0 --query_plan_join_swap_table=auto
    --use_hash_table_stats_for_join_reordering=0 --collect_hash_table_stats_during_joins=0
    --enable_join_runtime_filters=0 --enable_parallel_replicas=0 --explain_query_plan_default=legacy
    --max_insert_threads=1 --max_threads=1 --max_block_size=1000000"

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

${CLICKHOUSE_CLIENT} ${SETTINGS} --query "
    CREATE TABLE ice (k String) ENGINE = IcebergLocal('${LAKE}/sorted/', 'Parquet');
    INSERT INTO ice SELECT leftPad(toString(intDiv(number, 20)), 8, '0') FROM numbers(100000)
    SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_max_dictionary_size = 0,
        output_format_parquet_row_group_size = 100000, output_format_parquet_compression_method = 'zstd';
    SELECT count(), uniqExact(k) FROM ice;"

for estimate in 1 0
do
    echo "--- estimate_distinct_values_from_metadata = ${estimate}"
    ${CLICKHOUSE_CLIENT} ${SETTINGS} --estimate_distinct_values_from_metadata=${estimate} --query "
        EXPLAIN actions = 1, keep_logical_steps = 1 SELECT count() FROM ice a JOIN ice b ON a.k = b.k" \
        | grep -oE 'ResultRows: [0-9]+' | head -n 1
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE ice"
rm -rf "${LAKE}"
