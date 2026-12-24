#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 (MinIO)

# At the default settings, a cluster read of Parquet files splits a file larger than
# `cluster_table_function_buckets_batch_size` into tasks, and keeps a smaller file as one task.
# An Iceberg file is cut on the `split_offsets` of the manifest, so the initiator does not read its footer.
# Neither does it for a smaller file of a listing, whose size is known from the listing,
# nor for a smaller file of a list of keys, whose size it gets with one metadata request.
# A file compressed as a whole stays one task.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
S3_DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${TABLE_PATH:?}"' EXIT

# Two files of several row groups each.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (id Int64, s String)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS output_format_parquet_row_group_size = 10000"

for i in 0 1; do
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 \
        --query "INSERT INTO ${TABLE} SELECT number + ${i} * 50000, toString(number) FROM numbers(50000)"
    ${CLICKHOUSE_CLIENT} --output_format_parquet_row_group_size=10000 --max_insert_threads=1 --s3_truncate_on_insert=1 \
        --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/f${i}.parquet', format = 'Parquet', structure = 'id Int64, s String')
                 SELECT number + ${i} * 50000, toString(number) FROM numbers(50000)"
done

# The writer may cut the row groups at other places, depending on the block sizes.
ICEBERG_ROW_GROUPS=$(${CLICKHOUSE_CLIENT} --query "SELECT sum(num_row_groups) FROM file('${CLICKHOUSE_TEST_UNIQUE_NAME}/data/*.parquet', 'ParquetMetadata')")
S3_ROW_GROUPS=$(${CLICKHOUSE_CLIENT} --query "SELECT sum(num_row_groups) FROM s3(s3_conn, filename = '${S3_DIR}/*.parquet', format = 'ParquetMetadata')")
echo "--- more row groups than files"
echo $(( ICEBERG_ROW_GROUPS > 2 )) $(( S3_ROW_GROUPS > 2 ))

CHECK="SELECT count(), sum(id), sum(length(s))"
S3_FN="s3Cluster('test_cluster_two_shards_localhost', s3_conn, filename = '${S3_DIR}/*.parquet', format = 'Parquet', structure = 'id Int64, s String')"

function read_iceberg()
{
    local name=$1
    shift
    echo "--- iceberg: ${name}"
    ${CLICKHOUSE_CLIENT} --log_comment="${CLICKHOUSE_TEST_UNIQUE_NAME}_iceberg_${name}" \
        --enable_parallel_replicas=1 --max_parallel_replicas=2 --cluster_for_parallel_replicas='test_cluster_two_shards_localhost' \
        --parallel_replicas_for_cluster_engines=1 --parallel_replicas_for_object_storage_tables=1 "$@" --query "${CHECK} FROM ${TABLE}"
}

function read_s3()
{
    local name=$1
    shift
    echo "--- s3: ${name}"
    ${CLICKHOUSE_CLIENT} --log_comment="${CLICKHOUSE_TEST_UNIQUE_NAME}_s3_${name}" "$@" --query "${CHECK} FROM ${S3_FN}"
}

read_iceberg file --cluster_table_function_split_granularity=file
read_iceberg default
read_iceberg batch_1 --cluster_table_function_buckets_batch_size=1 --cluster_table_function_split_by_split_offsets=1
# The initiator reads the footers here, which shows that the check below can see it.
read_iceberg batch_1_no_offsets --cluster_table_function_buckets_batch_size=1 --cluster_table_function_split_by_split_offsets=0

read_s3 file --cluster_table_function_split_granularity=file
read_s3 default
# No offsets for a listed file: the initiator reads the footers to split them.
read_s3 batch_1 --cluster_table_function_buckets_batch_size=1

function print_tasks()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    ${CLICKHOUSE_CLIENT} --param_iceberg_row_groups="${ICEBERG_ROW_GROUPS}" --param_s3_row_groups="${S3_ROW_GROUPS}" --param_names="$1" --query "
    SELECT
        i.name,
        multiIf(
            i.files + sum(q.files) AS tasks = 2, 'a task per file',
            tasks = if(startsWith(i.name, 'iceberg'), {iceberg_row_groups:UInt64}, {s3_row_groups:UInt64}), 'a task per row group',
            toString(tasks)),
        i.footers > 0 AS read_footers
    FROM
    (
        SELECT
            query_id,
            replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', '') AS name,
            ProfileEvents['EngineFileLikeReadFiles'] AS files,
            ProfileEvents['ParquetMetadataCacheMisses'] + ProfileEvents['ParquetMetadataCacheHits'] + ProfileEvents['ParquetFooterReadMicroseconds'] AS footers
        FROM system.query_log
        WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday()
            AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%' AND name LIKE {names:String}
    ) AS i
    INNER JOIN
    (
        SELECT initial_query_id, ProfileEvents['EngineFileLikeReadFiles'] AS files
        FROM system.query_log
        WHERE type = 'QueryFinish' AND NOT is_initial_query AND event_date >= yesterday()
    ) AS q ON q.initial_query_id = i.query_id
    GROUP BY i.name, i.files, i.footers
    ORDER BY i.name"
}

echo "--- tasks, the initiator read footers"
print_tasks '%'

S3_FN="s3Cluster('test_cluster_two_shards_localhost', s3_conn, filename = '${S3_DIR}/f{0,1}.parquet', format = 'Parquet', structure = 'id Int64, s String')"
read_s3 keys_default
# A key larger than the batch is split, after one metadata request for its size.
read_s3 keys_batch_1 --cluster_table_function_buckets_batch_size=1
# A missing key is skipped by the worker, as for a whole-file task.
S3_FN="s3Cluster('test_cluster_two_shards_localhost', s3_conn, filename = '${S3_DIR}/f{0,1,9}.parquet', format = 'Parquet', structure = 'id Int64, s String')"
read_s3 keys_missing --s3_ignore_file_doesnt_exist=1

echo "--- keys: tasks, the initiator read footers"
print_tasks 's3_keys_batch_1'
print_tasks 's3_keys_default'

# A compressed file stays one task: its footer cannot be read without decompressing the whole file.
for i in 0 1; do
    ${CLICKHOUSE_CLIENT} --output_format_parquet_row_group_size=10000 --max_insert_threads=1 --s3_truncate_on_insert=1 \
        --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/gz/f${i}.parquet.gz', format = 'Parquet', structure = 'id Int64, s String')
                 SELECT number + ${i} * 50000, toString(number) FROM numbers(50000)"
    ${CLICKHOUSE_CLIENT} --output_format_parquet_row_group_size=10000 --max_insert_threads=1 --s3_truncate_on_insert=1 \
        --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/gzip_method/f${i}.parquet', format = 'Parquet', structure = 'id Int64, s String', compression_method = 'gzip')
                 SELECT number + ${i} * 50000, toString(number) FROM numbers(50000)"
done
S3_FN="s3Cluster('test_cluster_two_shards_localhost', s3_conn, filename = '${S3_DIR}/gz/*.parquet.gz', format = 'Parquet', structure = 'id Int64, s String')"
read_s3 compressed_by_extension --cluster_table_function_buckets_batch_size=1 --use_parquet_metadata_cache=0
S3_FN="s3Cluster('test_cluster_two_shards_localhost', s3_conn, filename = '${S3_DIR}/gzip_method/*.parquet', format = 'Parquet', structure = 'id Int64, s String', compression_method = 'gzip')"
read_s3 compressed_by_method --cluster_table_function_buckets_batch_size=1 --use_parquet_metadata_cache=0

echo "--- compressed: tasks, the initiator read footers"
print_tasks 's3_compressed%'

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
