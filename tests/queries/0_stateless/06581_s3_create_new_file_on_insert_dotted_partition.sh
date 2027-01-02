#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
prefix="${CLICKHOUSE_TEST_UNIQUE_NAME}/exports.v1"
for x in 1 2; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/p_{_partition_id}_part.tsv', format=TSV, structure='p String, x UInt8')
        PARTITION BY p SETTINGS s3_create_new_file_on_insert=1, s3_truncate_on_insert=0 VALUES ('a.b', $x)"
done
# The second object of partition 'a.b' must leave the first name of partition 'a.1.b' free.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${prefix}/p_{_partition_id}_part.tsv', format=TSV, structure='p String, x UInt8')
        PARTITION BY p SETTINGS s3_create_new_file_on_insert=1, s3_truncate_on_insert=0 VALUES ('a.1.b', 3);
    SELECT _file, p, x FROM s3(s3_conn, filename='${prefix}/*.tsv', format=TSV, structure='p String, x UInt8') ORDER BY x"
