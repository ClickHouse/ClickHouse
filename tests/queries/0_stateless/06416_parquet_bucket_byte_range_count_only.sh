#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro for its metadata

# `SELECT count()` over the bucket tasks of a cluster table function is answered from the Parquet footer
# alone, without reading the data. Every task must report the rows of its own piece of the file: the row
# groups that start in its byte range with `cluster_table_function_split_by_split_offsets = 1`, or the row
# group ids it was given otherwise. The sum over the tasks is the row count of the file, whatever the size
# of a task and whether the footer comes from the Parquet metadata cache or is read again.
# Behaviour documented for `cluster_table_function_split_granularity` and
# `cluster_table_function_split_by_split_offsets` in docs/en/operations/settings/settings.md.
# The position deletes of the first data file keep `IcebergMetadata::totalRows` from answering the count
# from the manifest, so the count of the second, delete-free data file comes from its Parquet footer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
trap 'rm -rf "${TABLE_PATH:?}"' EXIT

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
# The row group size of the data files comes from the table, not from the INSERT query.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (id Int64, s String)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS output_format_parquet_row_group_size = 100, output_format_parquet_row_group_size_bytes = 536870912"
for i in 0 1; do
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 --async_insert=0 \
        --query "INSERT INTO ${TABLE} SELECT number + ${i} * 3000 AS id, toString(number) AS s FROM numbers(3000)"
done
echo "--- two data files of more than twenty row groups"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() = 2, sum(num_row_groups) > 20 FROM file('${TABLE_PATH}data/*.parquet', ParquetMetadata)"

# One row of the first data file only: the second one keeps no delete and is counted from its footer.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DELETE WHERE id = 7"

CLUSTER_FN="icebergLocalCluster('test_cluster_two_shards_localhost', '${TABLE_PATH}', 'Parquet')"
PINNED="cluster_table_function_split_granularity = 'bucket', optimize_count_from_files = 1,
        optimize_trivial_count_query = 1, use_cache_for_count_from_files = 0, use_query_condition_cache = 0"

count_only()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${CLUSTER_FN} SETTINGS ${PINNED}, ${1}"
}

echo "--- byte ranges, all row groups of a file in one task"
count_only "cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 1048576, use_parquet_metadata_cache = 1"
echo "--- byte ranges, one row group per task"
count_only "cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 1, use_parquet_metadata_cache = 1"
echo "--- row group ids, all row groups of a file in one task"
count_only "cluster_table_function_split_by_split_offsets = 0, cluster_table_function_buckets_batch_size = 1048576, use_parquet_metadata_cache = 1"
echo "--- byte ranges, footer read again for every task"
count_only "cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 1048576, use_parquet_metadata_cache = 0"
# Without the cache every task reads the footer again and selects its own row groups. With one row group
# per task every task holds a strict subset of its file, so a task that reported the rows of the whole file
# instead of the rows of its own row group would make the sum many times the row count of the table.
echo "--- byte ranges, one row group per task, footer read again for every task"
count_only "cluster_table_function_split_by_split_offsets = 1, cluster_table_function_buckets_batch_size = 1, use_parquet_metadata_cache = 0"
echo "--- row group ids, one row group per task, footer read again for every task"
count_only "cluster_table_function_split_by_split_offsets = 0, cluster_table_function_buckets_batch_size = 1, use_parquet_metadata_cache = 0"

echo "--- the same count over whole files"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM ${CLUSTER_FN}
    SETTINGS cluster_table_function_split_granularity = 'file', optimize_count_from_files = 1,
        optimize_trivial_count_query = 1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
