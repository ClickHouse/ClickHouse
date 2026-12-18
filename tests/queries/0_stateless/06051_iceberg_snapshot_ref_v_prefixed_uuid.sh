#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires MinIO and the Avro library (Iceberg)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg_snapshot_refs.lib
. "$CUR_DIR"/iceberg_snapshot_refs.lib

set -eo pipefail
CH="$CH --iceberg_list_only_v_prefixed_metadata_files=1"
UUID_A='6f6f6407-c6a5-465f-a808-ea8900e35a38'
UUID_B='a90eed4c-f74b-4e5b-b630-096fb9d09021'
SOURCE_PATH="06051_iceberg_snapshot_ref_v_prefixed_uuid/${CLICKHOUSE_TEST_UNIQUE_NAME}/source"
TABLE_PATH="06051_iceberg_snapshot_ref_v_prefixed_uuid/${CLICKHOUSE_TEST_UNIQUE_NAME}/target"
SOURCE_TABLE="t_iceberg_ref_v_prefix_source_${CLICKHOUSE_DATABASE}"
TABLE="t_iceberg_ref_v_prefix_target_${CLICKHOUSE_DATABASE}"
PINNED_TABLE="t_iceberg_ref_v_prefix_pinned_${CLICKHOUSE_DATABASE}"

copy_object()
{
    $CH --query "
        INSERT INTO FUNCTION s3(s3_conn, filename = '$2', format = 'RawBLOB')
        SELECT * FROM s3(s3_conn, filename = '$1', format = 'RawBLOB')"
}

copy_files()
{
    local f files
    files=$($CH --query "SELECT _file FROM s3(s3_conn, filename = '${SOURCE_PATH}/$1/$2', format = 'One') ORDER BY _file")
    for f in $files; do
        copy_object "${SOURCE_PATH}/$1/${f}" "${TABLE_PATH}/$1/${f}"
    done
}

$CH --query "
    DROP TABLE IF EXISTS ${PINNED_TABLE};
    DROP TABLE IF EXISTS ${TABLE};
    DROP TABLE IF EXISTS ${SOURCE_TABLE};
    CREATE TABLE ${SOURCE_TABLE} (x Int32) ENGINE = IcebergS3(s3_conn, filename = '${SOURCE_PATH}');
    INSERT INTO ${SOURCE_TABLE} VALUES (1);
    INSERT INTO ${SOURCE_TABLE} VALUES (2);"

# Re-root all referenced files under the target location, then leave only `v`-prefixed UUID metadata files.
copy_files data '*'
copy_files metadata '*.avro'
copy_object "${SOURCE_PATH}/metadata/v2.metadata.json" "${TABLE_PATH}/metadata/v2-${UUID_A}.metadata.json"
copy_object "${SOURCE_PATH}/metadata/v3.metadata.json" "${TABLE_PATH}/metadata/v3-${UUID_B}.metadata.json"

$CH --query "
    CREATE TABLE ${TABLE} ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')
    SETTINGS iceberg_metadata_file_path = 'metadata/v3-${UUID_B}.metadata.json'"
echo "pinned_create"
expect_iceberg_error BAD_ARGUMENTS "without iceberg_metadata_file_path" \
    "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'release')"
$CH --query "DROP TABLE ${TABLE}"

$CH --query "CREATE TABLE ${TABLE} ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'release')" > /dev/null

# Pin the file that actually contains release, while it is still the latest version.
# Without the explicit pin guard, DROP could otherwise fail for an unrelated reason.
$CH --query "
    CREATE TABLE ${PINNED_TABLE} ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')
    SETTINGS iceberg_metadata_file_path = 'metadata/v00004-${UUID_B}.metadata.json'"
echo "pinned_ref_count"
$CH --query "SELECT count() FROM ${PINNED_TABLE} SETTINGS iceberg_ref = 'release'"
echo "pinned_drop"
expect_iceberg_error BAD_ARGUMENTS "without iceberg_metadata_file_path" \
    "ALTER TABLE ${PINNED_TABLE} EXECUTE drop_snapshot_ref(name = 'release')"

$CH --query "INSERT INTO ${TABLE} VALUES (3)"

echo "ref_count"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'release'"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'release')" > /dev/null
echo "read_dropped"
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'release' does not exist" \
    "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'release'"
# Dropping the ref on the live table must not modify historical metadata.
echo "pinned_ref_after_drop"
$CH --query "SELECT count() FROM ${PINNED_TABLE} SETTINGS iceberg_ref = 'release'"
echo "main_count"
$CH --query "SELECT count() FROM ${TABLE}"
echo "metadata_files"
$CH --query "SELECT _file FROM s3(s3_conn, filename = '${TABLE_PATH}/metadata/*.metadata.json', format = 'One') ORDER BY _file"

$CH --query "DROP TABLE ${PINNED_TABLE}; DROP TABLE ${TABLE}; DROP TABLE ${SOURCE_TABLE}"
