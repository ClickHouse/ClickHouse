#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs and MinIO are not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# The change data feed of a commit that deletes rows with a deletion vector. The rows of such a commit are
# found by reading the data file and keeping only the rows that the deletion vector has added. When the data
# file was read by delta-kernel-rs, in batches of 1000 rows, there were two defects:
# - A batch without deleted rows came back empty, and it was taken for the end of the change data feed:
#   the deleted rows and every later commit were lost.
# - The batches after the batch with the last deleted row were not filtered at all (a defect of delta-kernel-rs),
#   so their rows were returned as deleted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}/t"

function put_object()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${TABLE_PATH}/$1', format = 'RawBLOB', structure = 'data String')
        FORMAT RawBLOB"
}

function put_data_file()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${TABLE_PATH}/$1', format = 'Parquet', structure = 'id Nullable(Int64)')
        $2 SETTINGS output_format_parquet_compression_method = 'none'"
}

function object_size()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT _size FROM s3(s3_conn, filename = '${TABLE_PATH}/$1', format = 'Parquet') LIMIT 1"
}

# Version 0: an empty table with deletion vectors and the change data feed enabled.
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}'
echo -n "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\",\"changeDataFeed\"]}}
{\"metaData\":{\"id\":\"${CLICKHOUSE_TEST_UNIQUE_NAME}\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"${SCHEMA}\",\"partitionColumns\":[],\"configuration\":{\"delta.enableChangeDataFeed\":\"true\",\"delta.enableDeletionVectors\":\"true\"},\"createdTime\":1700000000000}}
" | put_object "_delta_log/00000000000000000000.json"

# Version 1: a data file with 3000 rows, which is three batches of delta-kernel-rs.
put_data_file "a.parquet" "SELECT number FROM numbers(3000)"
SIZE_A=$(object_size "a.parquet")
echo -n "{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":${SIZE_A},\"modificationTime\":1700000001000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":3000}\"}}
" | put_object "_delta_log/00000000000000000001.json"

# Version 2: a DELETE of the rows 1500..1509 with a deletion vector, stored inline in the log.
# Only the second batch of the data file has deleted rows: the first and the third ones have none.
DELETION_VECTOR='{"storageType":"i","pathOrInlineDv":"^Bg9^0rr910000000000iXQKl0rr91000r95c8Xg*Y=Hq?uz^u&056y&SXuC<osSG","sizeInBytes":52,"cardinality":10}'
echo -n "{\"remove\":{\"path\":\"a.parquet\",\"deletionTimestamp\":1700000002000,\"dataChange\":true,\"extendedFileMetadata\":true,\"partitionValues\":{},\"size\":${SIZE_A}}}
{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":${SIZE_A},\"modificationTime\":1700000001000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":3000}\",\"deletionVector\":${DELETION_VECTOR}}}
" | put_object "_delta_log/00000000000000000002.json"

# Version 3: one more data file.
put_data_file "b.parquet" "SELECT 10000 + number FROM numbers(5)"
SIZE_B=$(object_size "b.parquet")
echo -n "{\"add\":{\"path\":\"b.parquet\",\"partitionValues\":{},\"size\":${SIZE_B},\"modificationTime\":1700000003000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":5}\"}}
" | put_object "_delta_log/00000000000000000003.json"

echo "-- the table"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), min(id), max(id), countIf(id BETWEEN 1500 AND 1509) FROM deltaLake(s3_conn, filename = '${TABLE_PATH}')"

CHANGES="SELECT _commit_version, _change_type, count(), min(id), max(id) FROM deltaLake(s3_conn, filename = '${TABLE_PATH}')
    GROUP BY ALL ORDER BY ALL"

# All sources of the query read from one iterator of delta-kernel-rs, so one thread is the worst case.
for threads in 1 4
do
    echo "-- the DELETE alone, max_threads = ${threads}"
    ${CLICKHOUSE_CLIENT} --max_threads "${threads}" --delta_lake_snapshot_start_version 2 --delta_lake_snapshot_end_version 2 --query "${CHANGES}"

    echo "-- the DELETE and the next commit, max_threads = ${threads}"
    ${CLICKHOUSE_CLIENT} --max_threads "${threads}" --delta_lake_snapshot_start_version 2 --query "${CHANGES}"

    echo "-- all versions, max_threads = ${threads}"
    ${CLICKHOUSE_CLIENT} --max_threads "${threads}" --delta_lake_snapshot_start_version 1 --query "${CHANGES}"
done
