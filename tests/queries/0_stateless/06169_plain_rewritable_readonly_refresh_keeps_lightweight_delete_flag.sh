#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree
# Tag no-replicated-database: plain rewritable should not be shared between replicas

# A parts refresh of a read-only table must not forget that an active part has a lightweight delete mask: `count()`
# through a `Merge` table would then be answered from the row counts of the parts and include the deleted rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS merge_reader"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS writer SYNC"

disk_path="${CLICKHOUSE_DISKS_FILES}/06169/${CLICKHOUSE_DATABASE}/"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (key Int32) ORDER BY key
SETTINGS table_disk = true,
  disk = disk(
      name = 06169_writer_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${disk_path}')
"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number FROM numbers(100)"
${CLICKHOUSE_CLIENT} --query "
DELETE FROM writer WHERE key < 10 SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 2"
# A merge with the part inserted below would apply the mask.
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer"

# Without refresh_parts_interval: the refreshes below are the only ones.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader (key Int32) ORDER BY key
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = 06169_reader_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path}')
"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE merge_reader ENGINE = Merge(currentDatabase(), '^reader\$')"

# A `Merge` table counts from metadata only when these two settings are off.
merge_count="
SELECT count() FROM merge_reader SETTINGS optimize_trivial_count_query = 1, apply_patch_parts = 0, apply_mutations_on_fly = 0"

echo "initial load: $(${CLICKHOUSE_CLIENT} --query "$merge_count")"

${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 06169_reader_${CLICKHOUSE_DATABASE}"
echo "after a refresh that loads no part: $(${CLICKHOUSE_CLIENT} --query "$merge_count")"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number FROM numbers(100, 5)"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 06169_reader_${CLICKHOUSE_DATABASE}"
echo "after a refresh that loads a part without a mask: $(${CLICKHOUSE_CLIENT} --query "$merge_count")"
echo "direct count: $(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM reader")"

# Once the writer merges the masked part away, a refresh clears the flag again and the metadata count is used.
trivial_count="SELECT count() FROM (EXPLAIN $merge_count) WHERE explain LIKE '%Optimized trivial count%'"
echo "trivial count before the merge: $(${CLICKHOUSE_CLIENT} --query "$trivial_count")"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES writer"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE writer FINAL SETTINGS optimize_throw_if_noop = 1"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 06169_reader_${CLICKHOUSE_DATABASE}"
echo "after the writer merges away the masked part: $(${CLICKHOUSE_CLIENT} --query "$merge_count")"
echo "trivial count after the merge: $(${CLICKHOUSE_CLIENT} --query "$trivial_count")"

${CLICKHOUSE_CLIENT} --query "DROP TABLE merge_reader"
${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
