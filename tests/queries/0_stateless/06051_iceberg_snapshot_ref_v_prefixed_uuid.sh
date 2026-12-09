#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires MinIO and the Avro library (Iceberg)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --use_iceberg_metadata_files_cache=0 --iceberg_list_only_v_prefixed_metadata_files=1"
UUID_A='6f6f6407-c6a5-465f-a808-ea8900e35a38'
UUID_B='a90eed4c-f74b-4e5b-b630-096fb9d09021'
SOURCE_PATH="06051_iceberg_snapshot_ref_v_prefixed_uuid/${CLICKHOUSE_TEST_UNIQUE_NAME}/source"
TABLE_PATH="06051_iceberg_snapshot_ref_v_prefixed_uuid/${CLICKHOUSE_TEST_UNIQUE_NAME}/target"
SOURCE_TABLE="t_iceberg_ref_v_prefix_source_${CLICKHOUSE_DATABASE}"
TABLE="t_iceberg_ref_v_prefix_target_${CLICKHOUSE_DATABASE}"

copy_object()
{
    $CH --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '$2', format = 'RawBLOB')
        SELECT * FROM s3(s3_conn, filename = '$1', format = 'RawBLOB')"
}

copy_files()
{
    local f files
    files=$($CH --query "SELECT _file FROM s3(s3_conn, filename = '${SOURCE_PATH}/$1/$2', format = 'One') ORDER BY _file") || return 1
    for f in $files; do
        copy_object "${SOURCE_PATH}/$1/${f}" "${TABLE_PATH}/$1/${f}" || return 1
    done
}

$CH --query "
    CREATE TABLE ${SOURCE_TABLE} (x Int32) ENGINE = IcebergS3(s3_conn, filename = '${SOURCE_PATH}');
    INSERT INTO ${SOURCE_TABLE} VALUES (1);
    INSERT INTO ${SOURCE_TABLE} VALUES (2);"

# Re-root all referenced files under the target location, then leave only `v`-prefixed UUID metadata files.
copy_files data '*'
copy_files metadata '*.avro'
copy_object "${SOURCE_PATH}/metadata/v2.metadata.json" "${TABLE_PATH}/metadata/v2-${UUID_A}.metadata.json"
copy_object "${SOURCE_PATH}/metadata/v3.metadata.json" "${TABLE_PATH}/metadata/v3-${UUID_B}.metadata.json"

# Attach to the copied table. An explicit column list would call `createInitial` and throw
# `TABLE_ALREADY_EXISTS`, because v3 already has metadata. v3 is the metadata after both inserts.
# The engine setting pins this table object to that version, so read the committed reference below
# through an unpinned table function.
$CH --query "
    CREATE TABLE ${TABLE}
    ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')
    SETTINGS iceberg_metadata_file_path = 'metadata/v3-${UUID_B}.metadata.json'"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'release')" > /dev/null

echo "ref_count"
$CH --query "SELECT count() FROM icebergS3(s3_conn, filename = '${TABLE_PATH}') SETTINGS iceberg_ref = 'release'"

$CH --query "DROP TABLE ${TABLE}; DROP TABLE ${SOURCE_TABLE}"
