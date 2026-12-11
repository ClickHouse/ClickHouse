#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.zip', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$CURDIR/data_parquet/02969.zip"

for granularity in file bucket; do
    $CLICKHOUSE_CLIENT --query "SELECT '$granularity', count(), sum(cityHash64(*)) FROM s3Cluster('test_cluster_two_shards', s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.zip :: *.parquet') SETTINGS cluster_table_function_split_granularity = '$granularity'"
done
