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
CH="$CH --mutations_sync=2 --allow_expire_snapshots=1"

TABLE="t_iceberg_ref_truncate_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
$CH --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

# Use a partitioned table so `DROP PARTITION` would otherwise succeed.
$CH --query "CREATE TABLE ${TABLE} (x Int32, v Int32) ENGINE = IcebergLocal('${TABLE_PATH}') PARTITION BY (x) SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1, 42)"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'branch')" > /dev/null

expect_rejected()
{
    echo "$1"
    expect_iceberg_error BAD_ARGUMENTS "does not support the iceberg_ref setting" "$2 SETTINGS iceberg_ref = 'branch'"
}

before=$(sha256sum "${TABLE_PATH}metadata"/*.metadata.json)
expect_rejected truncate_with_ref "TRUNCATE TABLE ${TABLE}"
expect_rejected delete_with_ref "ALTER TABLE ${TABLE} DELETE WHERE x = 1"
expect_rejected update_with_ref "ALTER TABLE ${TABLE} UPDATE v = 0 WHERE x = 1"
expect_rejected drop_partition_with_ref "ALTER TABLE ${TABLE} DROP PARTITION 1"
expect_rejected add_column_with_ref "ALTER TABLE ${TABLE} ADD COLUMN y Nullable(Int32)"
expect_rejected expire_with_ref "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(retention_period = '1ms')"
[[ $(sha256sum "${TABLE_PATH}metadata"/*.metadata.json) == "$before" ]]

echo "main"
$CH --query "SELECT * FROM ${TABLE} FORMAT TSVWithNames"
echo "branch"
$CH --query "SELECT * FROM ${TABLE} SETTINGS iceberg_ref = 'branch' FORMAT TSVWithNames"

$CH --query "DROP TABLE ${TABLE}"
