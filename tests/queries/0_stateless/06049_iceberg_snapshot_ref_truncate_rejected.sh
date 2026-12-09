#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --mutations_sync=2 --async_insert=0"

TABLE="t_iceberg_ref_truncate_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

# `PARTITION BY` makes `DROP PARTITION` a real write. Without it the statement fails for another reason
# and the `iceberg_ref` rejection is not what the test observes.
$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') PARTITION BY (x) SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'branch')" > /dev/null

# Each statement is accepted when the `iceberg_ref` guard is absent. `main_count` then shows whether
# a write reached `main`. `expire_snapshots` is allowed, so without the guard it runs instead of
# stopping on `SUPPORT_IS_DISABLED`.
echo "truncate_with_ref"
$CH --query "TRUNCATE TABLE ${TABLE} SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "delete_with_ref"
$CH --query "ALTER TABLE ${TABLE} DELETE WHERE x = 1 SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "update_with_ref"
$CH --query "ALTER TABLE ${TABLE} UPDATE x = 0 WHERE x = 1 SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "drop_partition_with_ref"
$CH --query "ALTER TABLE ${TABLE} DROP PARTITION 1 SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "add_column_with_ref"
$CH --query "ALTER TABLE ${TABLE} ADD COLUMN y Nullable(Int32) SETTINGS iceberg_ref = 'branch'" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "expire_with_ref"
$CH --query "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(retention_period = '1ms') SETTINGS iceberg_ref = 'branch', allow_expire_snapshots = 1" 2>&1 | grep -o 'BAD_ARGUMENTS' | head -1

echo "main_count"
$CH --query "SELECT count() FROM ${TABLE}"

echo "branch_count"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'branch'"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
