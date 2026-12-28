#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: Iceberg needs Avro for its metadata
# Tag no-parallel: the columns cache is system-wide; the test drops it so that its reads are admitted, and asserts what they hit

# The bucket tasks of a file read through a cluster function return the rows of a local read, also when the Parquet
# metadata cache and the columns cache serve them without opening the file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
CLUSTER_FN="icebergLocalCluster('test_cluster_two_shards_localhost', '${TABLE_PATH}', 'Parquet')"
CHECK_QUERY="SELECT count(), sum(id), sum(length(s))"
CACHES="use_parquet_metadata_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1, use_query_condition_cache = 0"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
# The format settings of the data files are taken from the table, not from the INSERT query.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (id Int64, s String)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 536870912
"
# One data file of about 50 row groups.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 --max_threads=1 \
    --query "INSERT INTO ${TABLE} SELECT number, toString(number) FROM numbers(50000)"
ROW_GROUPS=$(${CLICKHOUSE_CLIENT} --query "SELECT sum(num_row_groups) FROM file('${TABLE_PATH}data/*.parquet', ParquetMetadata)")
${CLICKHOUSE_CLIENT} --query "SELECT ${ROW_GROUPS} > 10"

${CLICKHOUSE_CLIENT} --query "SYSTEM DROP COLUMNS CACHE"
echo "--- local"
${CLICKHOUSE_CLIENT} --query "${CHECK_QUERY} FROM ${TABLE}"

for split in "byte ranges" "row groups"; do
    if [ "${split}" = "byte ranges" ]; then
        SPLIT="cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 1"
    else
        SPLIT="cluster_table_function_split_by_split_offsets = 0, cluster_table_function_buckets_batch_size = 0"
    fi
    echo "--- ${split}"
    for run in first second uncached; do
        COLUMNS_CACHE=1
        [ "${run}" = "uncached" ] && COLUMNS_CACHE=0
        query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}_${RANDOM}"
        ${CLICKHOUSE_CLIENT} --query_id "${query_id}" --query "
            ${CHECK_QUERY} FROM ${CLUSTER_FN}
            SETTINGS cluster_table_function_split_granularity = 'bucket', ${SPLIT}, ${CACHES}, use_columns_cache = ${COLUMNS_CACHE}"
        ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
        # Each task looks the footer up. The tasks of the second run are read from the caches only; the uncached run opens
        # the file again.
        ${CLICKHOUSE_CLIENT} --query "
            SELECT '${run}', sum(ProfileEvents['ParquetMetadataCacheHits']) + sum(ProfileEvents['ParquetMetadataCacheMisses']) >= ${ROW_GROUPS},
                multiIf('${run}' = 'second', sum(ProfileEvents['ObjectStorageReadObjects']) = 0,
                    '${run}' = 'uncached', sum(ProfileEvents['ObjectStorageReadObjects']) > 0, NULL)
            FROM system.query_log
            WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query = 0
                AND initial_query_id IN (SELECT query_id FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${query_id}')"
    done
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
