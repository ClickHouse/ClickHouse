#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --use_iceberg_metadata_files_cache=0 --async_insert=0"

TABLE="t_iceberg_ref_truncate_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'branch')" > /dev/null

echo "truncate_with_ref"
$CH --query "TRUNCATE TABLE ${TABLE} SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "main_count"
$CH --query "SELECT count() FROM ${TABLE}"

echo "branch_count"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'branch'"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"

