#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs and MinIO are not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# A cluster table function in the `IN` subquery of another cluster table function. The nodes of the cluster
# run the `IN` subquery themselves, and the cluster function of the subquery must read its own files there,
# not take the files of the outer read from the initiator.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}/t"
CLUSTER="test_cluster_two_shards_localhost"

function put_object()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${TABLE_PATH}/$1', format = 'RawBLOB', structure = 'data String')
        FORMAT RawBLOB"
}

# A Delta Lake table with the change data feed enabled, and three versions, each adding a file of 100 rows.
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}'
echo -n "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":4}}
{\"metaData\":{\"id\":\"${CLICKHOUSE_TEST_UNIQUE_NAME}\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"${SCHEMA}\",\"partitionColumns\":[],\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"},\"createdTime\":1700000000000}}
" | put_object "_delta_log/00000000000000000000.json"

for version in 1 2 3
do
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${TABLE_PATH}/${version}.parquet', format = 'Parquet', structure = 'k Nullable(Int64), v Nullable(Int64)')
        SELECT ${version} * 1000 + number, ${version} FROM numbers(100)"
    SIZE=$(${CLICKHOUSE_CLIENT} --query "SELECT _size FROM s3(s3_conn, filename = '${TABLE_PATH}/${version}.parquet', format = 'Parquet') LIMIT 1")
    echo -n "{\"commitInfo\":{\"timestamp\":170000000${version}000,\"operation\":\"WRITE\"}}
{\"add\":{\"path\":\"${version}.parquet\",\"partitionValues\":{},\"size\":${SIZE},\"modificationTime\":170000000${version}000,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":100}\"}}
" | put_object "_delta_log/0000000000000000000${version}.json"
done

S3="s3(s3_conn, filename = '${TABLE_PATH}/*.parquet', format = 'Parquet')"
S3_CLUSTER="s3Cluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}/*.parquet', format = 'Parquet')"
DELTA="deltaLake(s3_conn, filename = '${TABLE_PATH}/')"
DELTA_CLUSTER="deltaLakeCluster('${CLUSTER}', s3_conn, filename = '${TABLE_PATH}/')"

declare -A FUNCTIONS=([s3]="${S3}" [s3Cluster]="${S3_CLUSTER}" [deltaLake]="${DELTA}" [deltaLakeCluster]="${DELTA_CLUSTER}")

function in_subquery()
{
    echo "-- $1 IN $2"
    ${CLICKHOUSE_CLIENT} --query "SELECT v, count() FROM ${FUNCTIONS[$1]} WHERE k IN (SELECT k FROM ${FUNCTIONS[$2]} WHERE v = 2) GROUP BY v ORDER BY v"
}

in_subquery s3 s3
in_subquery s3 s3Cluster
in_subquery s3Cluster s3
in_subquery s3Cluster s3Cluster

echo "-- s3Cluster NOT IN s3Cluster"
${CLICKHOUSE_CLIENT} --query "SELECT v, count() FROM ${S3_CLUSTER} WHERE k NOT IN (SELECT k FROM ${S3_CLUSTER} WHERE v = 2) GROUP BY v ORDER BY v"

echo "-- s3Cluster GLOBAL IN s3Cluster"
${CLICKHOUSE_CLIENT} --query "SELECT v, count() FROM ${S3_CLUSTER} WHERE k GLOBAL IN (SELECT k FROM ${S3_CLUSTER} WHERE v = 2) GROUP BY v ORDER BY v"

in_subquery deltaLakeCluster deltaLakeCluster

# The change data feed of one version in the `IN` subquery, filtering a snapshot of the table.
function change_data_feed_in_subquery()
{
    echo "-- the change data feed of version 2, $2, IN $1"
    ${CLICKHOUSE_CLIENT} --query "
        WITH changes AS
        (
            SELECT DISTINCT k FROM ${FUNCTIONS[$2]}
            SETTINGS delta_lake_snapshot_start_version = 2, delta_lake_snapshot_end_version = 2
        )
        SELECT v, count() FROM ${FUNCTIONS[$1]} WHERE k IN (SELECT k FROM changes) GROUP BY v ORDER BY v
        SETTINGS delta_lake_snapshot_version = 3, prefer_global_in_and_join = 1"
}

change_data_feed_in_subquery deltaLake deltaLake
change_data_feed_in_subquery deltaLakeCluster deltaLake
change_data_feed_in_subquery deltaLake deltaLakeCluster
change_data_feed_in_subquery deltaLakeCluster deltaLakeCluster
