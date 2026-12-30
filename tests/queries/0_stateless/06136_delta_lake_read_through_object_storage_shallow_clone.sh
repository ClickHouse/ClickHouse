#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test, depends on S3 and Azure
# Tag no-msan: delta-kernel-rs is not built with MSan

# A shallow clone read with `delta_lake_read_through_object_storage` references the data file and the deletion vector
# of its source table, outside of the directory of the clone.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

SRC="${CUR_DIR}/data_delta_lake/kernel_data/table-with-dv-small"
PARQUET="part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet"
DV="deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
USER_DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}"
AZURE="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;"
SETTINGS="SETTINGS delta_lake_read_through_object_storage = 1"
QUERY="SELECT arraySort(groupArray(value)), count() FROM"
trap 'rm -rf "$DIR" "${USER_DIR}_src" "${USER_DIR}_clone"' EXIT
rm -rf "$DIR" "${USER_DIR}_src" "${USER_DIR}_clone"

# The log of a clone of `table-with-dv-small` in $1, with its data file and deletion vector in the source directory URI $2.
write_clone_log()
{
    mkdir -p "$1/_delta_log"
    {
        grep -E '^\{"(protocol|metaData)"' "$SRC/_delta_log/00000000000000000000.json"
        echo "{\"add\":{\"path\":\"$2/$PARQUET\",\"partitionValues\":{},\"size\":635,\"modificationTime\":1677811178336,\"dataChange\":true,\"stats\":\"{\\\"numRecords\\\":10}\",\"deletionVector\":{\"storageType\":\"p\",\"pathOrInlineDv\":\"$2/$DV\",\"offset\":1,\"sizeInBytes\":36,\"cardinality\":2}}}"
    } > "$1/_delta_log/00000000000000000000.json"
}

echo '-- local'
write_clone_log "$DIR/clone" "file:$SRC"
$CLICKHOUSE_LOCAL -q "$QUERY deltaLakeLocal('$DIR/clone', $SETTINGS)"

echo '-- server, source inside user_files'
cp -r "$SRC" "${USER_DIR}_src"
write_clone_log "${USER_DIR}_clone" "file:${USER_DIR}_src"
$CLICKHOUSE_CLIENT -q "$QUERY deltaLakeLocal('${USER_DIR}_clone', $SETTINGS)"

echo '-- s3'
upload()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '$PREFIX/$1', format = RawBLOB)
        SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$2"
}
write_clone_log "$DIR/s3_clone" "s3a://test/$PREFIX/src"
upload "src/$PARQUET" "$SRC/$PARQUET"
upload "src/$DV" "$SRC/$DV"
upload "clone/_delta_log/00000000000000000000.json" "$DIR/s3_clone/_delta_log/00000000000000000000.json"
$CLICKHOUSE_CLIENT -q "$QUERY deltaLake(s3_conn, filename = '$PREFIX/clone/', $SETTINGS)"

echo '-- azure'
upload_azure()
{
    $CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION azureBlobStorage('$AZURE', 'cont', '$PREFIX/$1', 'RawBLOB') SELECT * FROM file('$2', 'RawBLOB')"
}
write_clone_log "$DIR/azure_clone" "abfss://cont@devstoreaccount1.dfs.core.windows.net/$PREFIX/azure_src"
upload_azure "azure_src/$PARQUET" "$SRC/$PARQUET"
upload_azure "azure_src/$DV" "$SRC/$DV"
upload_azure "azure_clone/_delta_log/00000000000000000000.json" "$DIR/azure_clone/_delta_log/00000000000000000000.json"
$CLICKHOUSE_CLIENT -q "$QUERY deltaLakeAzure('$AZURE', 'cont', '$PREFIX/azure_clone/', $SETTINGS)"
