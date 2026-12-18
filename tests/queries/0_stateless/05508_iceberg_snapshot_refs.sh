#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg_snapshot_refs.lib
. "$CUR_DIR"/iceberg_snapshot_refs.lib
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

set -eo pipefail
CH="$CH --use_iceberg_metadata_files_cache=0"

TABLE="t_iceberg_refs_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
$CH --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"

# Only normalize the expected snapshot ID. A different ID remains visible in the test output.
normalize_snapshot_id()
{
    sed "s/\t$1\t/\t<snapshot>\t/"
}

echo "phase1_external_branch"
for i in 1 2 3; do
    $CH --query "INSERT INTO ${TABLE} VALUES (${i})"
done

echo "default_count"
$CH --query "SELECT count() FROM ${TABLE}"

metadata="${TABLE_PATH}metadata"
external=$(iceberg_edit_metadata "$metadata" '
    .refs["feature/x"] = {type: "branch", "snapshot-id": (.snapshots[]
        | select((."parent-snapshot-id" // -1) == -1) | ."snapshot-id")}
    | ."last-updated-ms" += 1')
branch_id=$(jq -e '.refs["feature/x"]."snapshot-id"' "$external")

echo "read_external_name"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'feature/x'"

echo "ref_main_count"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

echo "unknown_ref"
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'missing' does not exist" \
    "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'missing'"

# Positive control: the snapshot ID must work on its own.
echo "snapshot_id_only"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_snapshot_id = ${branch_id}"

echo "ref_and_snapshot_id"
expect_iceberg_error BAD_ARGUMENTS "Time travel with timestamp, snapshot id and snapshot reference" \
    "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'feature/x', iceberg_snapshot_id = ${branch_id}"

# Use a future timestamp so only the mutual-exclusion check rejects the query.
echo "ref_and_timestamp"
expect_iceberg_error BAD_ARGUMENTS "Time travel with timestamp, snapshot id and snapshot reference" \
    "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'feature/x', iceberg_timestamp_ms = 4102444800000"

echo "drop_external_name"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'feature/x')" | normalize_snapshot_id "$branch_id"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"

echo "phase2_create_drop"
$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "INSERT INTO ${TABLE} VALUES (2)"

snap_id=$(jq -e '."current-snapshot-id"' "$(iceberg_latest_metadata "$metadata")")
echo "create_branch"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'probe')" | normalize_snapshot_id "$snap_id"

echo "create_tag"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'v1', type = 'tag')" | normalize_snapshot_id "$snap_id"

$CH --query "INSERT INTO ${TABLE} VALUES (3)"

echo "main_after_insert"
$CH --query "SELECT count() FROM ${TABLE}"
echo "branch_after_insert"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'probe'"
echo "tag_after_insert"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'v1'"

echo "if_not_exists"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'probe', if_not_exists = 1)" | normalize_snapshot_id "$snap_id"

echo "duplicate_ref"
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'probe' already exists" \
    "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'probe')"

echo "drop_main"
expect_iceberg_error BAD_ARGUMENTS "reserved Iceberg reference 'main'" \
    "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'main')"

echo "insert_with_ref"
expect_iceberg_error BAD_ARGUMENTS "does not support the iceberg_ref setting" \
    "INSERT INTO ${TABLE} SETTINGS iceberg_ref = 'probe' VALUES (9)"

echo "execute_without_gate"
expect_iceberg_error SUPPORT_IS_DISABLED "Iceberg snapshot references are experimental" \
    "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'other') SETTINGS allow_experimental_iceberg_snapshot_refs = 0"

echo "drop_probe"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'probe')" | normalize_snapshot_id "$snap_id"

echo "read_dropped"
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'probe' does not exist" \
    "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'probe'"

echo "if_exists"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'probe', if_exists = 1)"

echo "drop_missing"
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'probe' does not exist" \
    "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'probe')"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"

echo "phase3_schema"
$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'br')" > /dev/null
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'tg', type = 'tag')" > /dev/null
$CH --query "ALTER TABLE ${TABLE} ADD COLUMN y Nullable(Int32)"

echo "schema_default"
$CH --query "SELECT * FROM ${TABLE} LIMIT 0 FORMAT TSVWithNames"
echo "schema_main"
$CH --query "SELECT * FROM ${TABLE} LIMIT 0 SETTINGS iceberg_ref = 'main' FORMAT TSVWithNames"
echo "schema_branch"
$CH --query "SELECT * FROM ${TABLE} LIMIT 0 SETTINGS iceberg_ref = 'br' FORMAT TSVWithNames"
echo "schema_tag"
$CH --query "SELECT * FROM ${TABLE} LIMIT 0 SETTINGS iceberg_ref = 'tg' FORMAT TSVWithNames"

before=$(sha256sum "$metadata"/*.metadata.json)
echo "optimize_manifest_with_ref"
expect_iceberg_error NOT_IMPLEMENTED "MANIFEST is not supported with iceberg_snapshot_id" \
    "OPTIMIZE TABLE ${TABLE} MANIFEST SETTINGS iceberg_ref = 'br', allow_experimental_iceberg_compaction = 1"
echo "manifest_metadata_unchanged"
[[ $(sha256sum "$metadata"/*.metadata.json) == "$before" ]]
echo 1

snap_id=$(jq -e '."current-snapshot-id"' "$(iceberg_latest_metadata "$metadata")")
echo "create_slash_name"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'feature/x')" | normalize_snapshot_id "$snap_id"
echo "read_created_slash_name"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'feature/x'"
echo "drop_created_slash_name"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'feature/x')" | normalize_snapshot_id "$snap_id"

iceberg_edit_metadata "$metadata" '."current-snapshot-id" = null | ."last-updated-ms" += 1' > /dev/null

echo "create_without_current"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'from_id', snapshot_id = ${snap_id})" | normalize_snapshot_id "$snap_id"
echo "if_not_exists_without_current"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'from_id', snapshot_id = ${snap_id}, if_not_exists = 1)" | normalize_snapshot_id "$snap_id"
echo "if_not_exists_ignores_expired_snapshot_id"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'from_id', snapshot_id = 0, if_not_exists = 1)" | normalize_snapshot_id "$snap_id"
echo "create_requires_current"
expect_iceberg_error BAD_ARGUMENTS "requires a current snapshot" \
    "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'needs_current')"

$CH --query "DROP TABLE ${TABLE}"
