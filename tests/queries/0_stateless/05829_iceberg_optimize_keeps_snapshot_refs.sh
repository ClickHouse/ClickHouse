#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg_snapshot_refs.lib
. "$CUR_DIR"/iceberg_snapshot_refs.lib

set -eo pipefail
CH="$CH --mutations_sync=2"

TABLE="t_iceberg_ref_optimize_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
$CH --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "
    CREATE TABLE ${TABLE} (x Int32)
    ENGINE = IcebergLocal('${TABLE_PATH}')
    SETTINGS iceberg_format_version = 2, allow_experimental_iceberg_compaction = 1
"

$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "INSERT INTO ${TABLE} VALUES (2)"
$CH --query "INSERT INTO ${TABLE} VALUES (3)"

metadata_checksums()
{
    sha256sum "${TABLE_PATH}metadata"/*.metadata.json
}

# Check the query setting before adding a tag that would itself block compaction.
before="$(metadata_checksums)"
echo "optimize_main_ref"
expect_iceberg_error NOT_IMPLEMENTED "OPTIMIZE is not supported with iceberg_snapshot_id" \
    "OPTIMIZE TABLE ${TABLE} SETTINGS iceberg_ref = 'main', allow_experimental_iceberg_compaction = 1"

echo "optimize_main_metadata_unchanged"
[[ $(metadata_checksums) == "$before" ]]
echo 1

$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'keep', type = 'tag')" > /dev/null

echo "tag_before"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'keep'"

$CH --query "ALTER TABLE ${TABLE} DELETE WHERE x = 1"

echo "main_after_delete"
$CH --query "SELECT count() FROM ${TABLE}"

before="$(metadata_checksums)"
echo "optimize_with_ref"
expect_iceberg_error NOT_IMPLEMENTED "compaction would drop snapshot reference 'keep'" \
    "OPTIMIZE TABLE ${TABLE} SETTINGS allow_experimental_iceberg_compaction = 1"

echo "metadata_unchanged"
[[ $(metadata_checksums) == "$before" ]]
echo 1

echo "tag_after"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'keep'"

echo "main_after"
$CH --query "SELECT count() FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE}"
