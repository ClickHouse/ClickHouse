#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs and MinIO are not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# The change data feed of a Delta Lake table (`delta_lake_snapshot_start_version`) read with `deltaLakeCluster`.
# The change data feed is not distributed between the nodes of the cluster, so it must be read once,
# by the initiator. When delta-kernel-rs read the data files of the change data feed, every node of the
# cluster read it instead, and every change was returned once per node. When ClickHouse reads the data files,
# the query failed with a logical error for a file with a deletion vector and for a file of the change data feed,
# because the rows selected in the file and its additional columns are not sent to the nodes.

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
        INSERT INTO FUNCTION s3(s3_conn, filename = '${TABLE_PATH}/$1', format = 'Parquet', structure = '$2')
        $3 SETTINGS output_format_parquet_compression_method = 'none'"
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

# Version 1: a data file with the rows 0..99.
put_data_file "a.parquet" "id Nullable(Int64)" "SELECT number FROM numbers(100)"
SIZE_A=$(object_size "a.parquet")
ADD_A="\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":${SIZE_A},\"modificationTime\":1700000001000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":100}\""
REMOVE_A="\"path\":\"a.parquet\",\"dataChange\":true,\"extendedFileMetadata\":true,\"partitionValues\":{},\"size\":${SIZE_A}"
echo -n "{\"add\":{${ADD_A}}}
" | put_object "_delta_log/00000000000000000001.json"

# Version 2: a DELETE of the rows 10..19 with a deletion vector, stored inline in the log.
DELETION_VECTOR_2='{"storageType":"i","pathOrInlineDv":"^Bg9^0rr910000000000iXQKl0rr91000r95c8Xg3igCl3&*.p4GE1t5c9px5=-NB","sizeInBytes":52,"cardinality":10}'
echo -n "{\"remove\":{${REMOVE_A},\"deletionTimestamp\":1700000002000}}
{\"add\":{${ADD_A},\"deletionVector\":${DELETION_VECTOR_2}}}
" | put_object "_delta_log/00000000000000000002.json"

# Version 3: an UPDATE of the rows 5 and 6, which adds them to the deletion vector, writes the new values into
# another data file, and records the changes in a file of the change data feed.
DELETION_VECTOR_3='{"storageType":"i","pathOrInlineDv":"^Bg9^0rr910000000000iXQKl0rr91000xb5c8Xg1PO-b3igCl3&*.p4GE1t5c9px5=-NB","sizeInBytes":56,"cardinality":12}'
put_data_file "c.parquet" "id Nullable(Int64)" "SELECT 1000 + number FROM numbers(5, 2)"
SIZE_C=$(object_size "c.parquet")
put_data_file "_change_data/cdc.parquet" "id Nullable(Int64), _change_type Nullable(String)" \
    "SELECT * FROM values((5, 'update_preimage'), (1005, 'update_postimage'), (6, 'update_preimage'), (1006, 'update_postimage'))"
SIZE_CDC=$(object_size "_change_data/cdc.parquet")
echo -n "{\"remove\":{${REMOVE_A},\"deletionTimestamp\":1700000003000,\"deletionVector\":${DELETION_VECTOR_2}}}
{\"add\":{${ADD_A},\"deletionVector\":${DELETION_VECTOR_3}}}
{\"add\":{\"path\":\"c.parquet\",\"partitionValues\":{},\"size\":${SIZE_C},\"modificationTime\":1700000003000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":2}\"}}
{\"cdc\":{\"path\":\"_change_data/cdc.parquet\",\"partitionValues\":{},\"size\":${SIZE_CDC},\"dataChange\":false}}
" | put_object "_delta_log/00000000000000000003.json"

# Version 4: one more data file.
put_data_file "b.parquet" "id Nullable(Int64)" "SELECT 2000 + number FROM numbers(5)"
SIZE_B=$(object_size "b.parquet")
echo -n "{\"add\":{\"path\":\"b.parquet\",\"partitionValues\":{},\"size\":${SIZE_B},\"modificationTime\":1700000004000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":5}\"}}
" | put_object "_delta_log/00000000000000000004.json"

CLUSTER="test_cluster_one_shard_three_replicas_localhost"
AGGREGATES="count(), min(id), max(id)"
CHANGES="_commit_version, _change_type, ${AGGREGATES}"

echo "-- the table, deltaLake"
${CLICKHOUSE_CLIENT} --query "SELECT ${AGGREGATES} FROM deltaLake(s3_conn, filename = '${TABLE_PATH}')"

echo "-- the table, deltaLakeCluster"
${CLICKHOUSE_CLIENT} --query "SELECT ${AGGREGATES} FROM deltaLakeCluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}')"

echo "-- the change data feed, deltaLake"
${CLICKHOUSE_CLIENT} --delta_lake_snapshot_start_version 1 --query "
    SELECT ${CHANGES} FROM deltaLake(s3_conn, filename = '${TABLE_PATH}') GROUP BY ALL ORDER BY ALL"

echo "-- the change data feed, deltaLakeCluster"
${CLICKHOUSE_CLIENT} --delta_lake_snapshot_start_version 1 --query "
    SELECT ${CHANGES} FROM deltaLakeCluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}') GROUP BY ALL ORDER BY ALL"

echo "-- the change data feed of the versions 2 and 3, deltaLakeCluster"
${CLICKHOUSE_CLIENT} --delta_lake_snapshot_start_version 2 --delta_lake_snapshot_end_version 3 --query "
    SELECT ${CHANGES} FROM deltaLakeCluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}') GROUP BY ALL ORDER BY ALL"

echo "-- the change data feed, deltaLakeS3Cluster"
${CLICKHOUSE_CLIENT} --delta_lake_snapshot_start_version 1 --query "
    SELECT ${CHANGES} FROM deltaLakeS3Cluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}') GROUP BY ALL ORDER BY ALL"

echo "-- the change data feed, deltaLake with parallel replicas"
${CLICKHOUSE_CLIENT} --delta_lake_snapshot_start_version 1 \
    --enable_parallel_replicas 1 --max_parallel_replicas 3 --cluster_for_parallel_replicas "${CLUSTER}" --parallel_replicas_for_cluster_engines 1 --query "
    SELECT ${CHANGES} FROM deltaLake(s3_conn, filename = '${TABLE_PATH}') GROUP BY ALL ORDER BY ALL"
