#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test, depends on S3 and Azure
# Tag no-msan: delta-kernel-rs is not built with MSan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}"
S3="http://localhost:11111/test/${PREFIX}"
AZURE="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;"
SETTINGS="SETTINGS delta_lake_read_through_object_storage = 1"

rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT -m -q "
SET allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
CREATE TABLE t_write (id Int32, s String) ENGINE = DeltaLakeLocal('$DIR/t', Parquet);
INSERT INTO t_write VALUES (1, 'a');
INSERT INTO t_write VALUES (2, 'b'), (3, 'c');
INSERT INTO t_write VALUES (4, 'd');
DROP TABLE t_write;
"

(cd "$DIR/t" && find . -type f -printf '%P\n') | while read -r file; do
    echo "INSERT INTO FUNCTION s3('$S3/t/$file', 'test', 'testtest', 'RawBLOB') SELECT * FROM file('$DIR/t/$file', 'RawBLOB');"
    echo "INSERT INTO FUNCTION azureBlobStorage('$AZURE', 'cont', '$PREFIX/t/$file', 'RawBLOB') SELECT * FROM file('$DIR/t/$file', 'RawBLOB');"
done | $CLICKHOUSE_CLIENT -m

function check()
{
    $CLICKHOUSE_CLIENT -m -q "
    SET parallel_replicas_for_cluster_engines = 0;
    SELECT groupArray((id, s)) FROM (SELECT id, s FROM $1 ORDER BY id);
    SELECT groupArray((id, s)) FROM (SELECT id, s FROM $1 ORDER BY id) SETTINGS delta_lake_snapshot_version = 2;
    SELECT DISTINCT _data_lake_snapshot_version FROM $1;
    "
}

echo '-- local'
check "deltaLakeLocal('$DIR/t', $SETTINGS)"

echo '-- s3'
check "deltaLake('$S3/t/', 'test', 'testtest', $SETTINGS)"

echo '-- azure'
check "deltaLakeAzure('$AZURE', 'cont', '$PREFIX/t/', $SETTINGS)"

echo '-- table'
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE t_read ENGINE = DeltaLake('$S3/t/', 'test', 'testtest') $SETTINGS;
SELECT count() FROM t_read;
DROP TABLE t_read;
"

echo '-- missing table'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM deltaLakeLocal('$DIR/missing', $SETTINGS)" 2>&1 | grep -o -m1 "DELTA_KERNEL_ERROR\|FILE_DOESNT_EXIST\|BAD_ARGUMENTS\|CANNOT_EXTRACT_TABLE_STRUCTURE" | head -1

rm -rf "$DIR"
