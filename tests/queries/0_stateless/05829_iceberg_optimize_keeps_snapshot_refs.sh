#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Data compaction rebuilds Iceberg metadata and used to drop every ref except `main`.
# `OPTIMIZE` must reject that rewrite before it writes a new metadata file, and the tag must keep its rows.
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --mutations_sync=2"

TABLE="t_iceberg_ref_optimize_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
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

metadata_versions()
{
    find "${TABLE_PATH}metadata" -name 'v*.metadata.json' | wc -l | tr -d ' '
}

# `OPTIMIZE` rejects `iceberg_ref` before it looks for a named ref. This table has none, so the
# rejection is that check. A table that already has a tag also fails inside compaction.
versions_before_main="$(metadata_versions)"
echo "optimize_main_ref"
$CH --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE} SETTINGS iceberg_ref = 'main'" 2>&1 | grep -o 'NOT_IMPLEMENTED' | head -1

echo "optimize_main_metadata_unchanged"
if [ "$(metadata_versions)" = "${versions_before_main}" ]; then echo 1; else echo 0; fi

$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'keep', type = 'tag')" > /dev/null

echo "tag_before"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'keep'"

$CH --query "ALTER TABLE ${TABLE} DELETE WHERE x = 1"

echo "main_after_delete"
$CH --query "SELECT count() FROM ${TABLE}"

versions_before="$(metadata_versions)"
echo "optimize_with_ref"
$CH --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -o 'NOT_IMPLEMENTED' | head -1

echo "metadata_unchanged"
if [ "$(metadata_versions)" = "${versions_before}" ]; then echo 1; else echo 0; fi

echo "tag_after"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'keep'"

echo "main_after"
$CH --query "SELECT count() FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE}"
