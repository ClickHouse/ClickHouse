#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-random-detach: the test checks that the parts that vanished from the disk are in the `Deleting` state in
#   `system.parts` after the refresh of a read-only table, and a reattached table does not have these parts at all

# A refresh of a read-only table must drop the parts that the writer removed: their directories are gone,
# so reading them fails.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS writer SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS reader SYNC"

disk_path="${CLICKHOUSE_DISKS_FILES}/05832/${CLICKHOUSE_DATABASE}/"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (x UInt64) ORDER BY x
SETTINGS table_disk = true, old_parts_lifetime = 0, cleanup_delay_period = 0, max_cleanup_delay_period = 1,
  cleanup_delay_period_random_add = 0,
  disk = disk(
      name = 05832_writer_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${disk_path}')
"

${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number FROM numbers(10)"

# Without refresh_parts_interval: the refresh below is the only one.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader (x UInt64) ORDER BY x
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = 05832_reader_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path}')
"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader"

${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE writer"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number FROM numbers(100, 5)"

# Until the writer has removed everything but the new part (selecting `_state` makes system.parts return all parts).
while clickhouse_test_time_left; do
    [[ $(${CLICKHOUSE_CLIENT} --query "
        SELECT countIf(_state != 'Active') = 0 AND count() = 1 FROM system.parts
        WHERE database = currentDatabase() AND table = 'writer'") == 1 ]] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader"
${CLICKHOUSE_CLIENT} --query "
SELECT
    (SELECT groupArraySorted(10)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'reader' AND active)
  = (SELECT groupArraySorted(10)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'writer' AND active)"
# The removed part is forgotten, not kept as an old part.
${CLICKHOUSE_CLIENT} --query "
SELECT _state, count() FROM system.parts
WHERE database = currentDatabase() AND table = 'reader' GROUP BY _state ORDER BY _state"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"

# A writer created again on the same path gives its new parts the names of the removed ones.
disk_path_2="${CLICKHOUSE_DISKS_FILES}/05832/${CLICKHOUSE_DATABASE}_2/"
writer2_ddl="
CREATE TABLE writer2 (x UInt64) ORDER BY tuple()
SETTINGS table_disk = true, old_parts_lifetime = 0, cleanup_delay_period = 0, max_cleanup_delay_period = 1,
  cleanup_delay_period_random_add = 0,
  disk = disk(
      name = 05832_writer2_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${disk_path_2}')"

${CLICKHOUSE_CLIENT} --query "$writer2_ddl"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer2"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer2 SELECT number * 2 FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer2 SELECT number * 2 FROM numbers(2)"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader2 (x UInt64) ORDER BY tuple()
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = 05832_reader2_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path_2}')
"

# The query condition cache remembers that all_1_1_0 has no row with x = 1 (its rows 0 and 2 keep it from being pruned).
# The uncompressed cache is keyed by the file path, which the new all_1_1_0 shares, so it is off.
filtered_count="SELECT count() FROM reader2 PREWHERE x = 1
    SETTINGS use_query_condition_cache = 1, use_skip_indexes = 0, use_uncompressed_cache = 0"
${CLICKHOUSE_CLIENT} --query "
SELECT groupArraySorted(10)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'reader2' AND active"
${CLICKHOUSE_CLIENT} --query "$filtered_count"

${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES writer2"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE writer2 FINAL"
while clickhouse_test_time_left; do
    [[ $(${CLICKHOUSE_CLIENT} --query "
        SELECT countIf(_state != 'Active') = 0 AND count() = 1 FROM system.parts
        WHERE database = currentDatabase() AND table = 'writer2'") == 1 ]] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader2_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "
SELECT groupArraySorted(10)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'reader2' AND active"

# The new all_1_1_0 is covered by the reader's all_1_2_1, whose directory is gone.
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer2 SYNC"
${CLICKHOUSE_CLIENT} --query "$writer2_ddl"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer2 SELECT 1 FROM numbers(5)"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader2_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader2 SETTINGS use_uncompressed_cache = 0"
${CLICKHOUSE_CLIENT} --query "$filtered_count"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader2 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer2 SYNC"

# The parts a merge replaced are still listed at the first refresh, so the reader keeps them `Deleting`, and they are gone
# at the next one. They must not hide the new parts that reuse their names.
disk_path_3="${CLICKHOUSE_DISKS_FILES}/05832/${CLICKHOUSE_DATABASE}_3/"
writer3_ddl="
CREATE TABLE writer3 (x UInt64) ORDER BY tuple()
SETTINGS table_disk = true, old_parts_lifetime = 3600,
  disk = disk(
      name = 05832_writer3_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${disk_path_3}')"

${CLICKHOUSE_CLIENT} --query "$writer3_ddl"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES writer3"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer3 VALUES (1)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer3 VALUES (2)"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader3 (x UInt64) ORDER BY tuple()
SETTINGS table_disk = true,
  disk = disk(
      readonly = true,
      name = 05832_reader3_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path_3}')
"

reader3_parts="
SELECT groupArray((name, _state)) FROM (
    SELECT name, _state FROM system.parts WHERE database = currentDatabase() AND table = 'reader3' ORDER BY name)"

${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES writer3"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE writer3 FINAL"
# `grabOldParts` skips a part while a query holds it, as in 04089_merge_tree_refresh_after_merge.
for _ in {1..50}; do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader3_${CLICKHOUSE_DATABASE}"
    [[ $(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'reader3' AND _state = 'Outdated'") == 0 ]] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "$reader3_parts"

${CLICKHOUSE_CLIENT} --query "DROP TABLE writer3 SYNC"
for _ in {1..50}; do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader3_${CLICKHOUSE_DATABASE}"
    [[ $(${CLICKHOUSE_CLIENT} --query "$reader3_parts") == "[]" ]] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} --query "$reader3_parts"

${CLICKHOUSE_CLIENT} --query "$writer3_ddl"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer3 SELECT 1 FROM numbers(5)"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader3_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader3 SETTINGS use_uncompressed_cache = 0"

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader3 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer3 SYNC"

# A query that still holds a forgotten part delays its destructor: the part the writer then creates under its name, with another
# index granularity, must not read its cached marks.
disk_path_4="${CLICKHOUSE_DISKS_FILES}/05832/${CLICKHOUSE_DATABASE}_4/"
writer4_ddl()
{
    echo "
CREATE TABLE writer4 (x UInt64) ORDER BY x
SETTINGS table_disk = true, index_granularity = $1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
  disk = disk(
      name = 05832_writer4_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      metadata_snapshot_write_delay_ms = 0,
      path = '${disk_path_4}')"
}

${CLICKHOUSE_CLIENT} --query "$(writer4_ddl 1)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer4 SELECT 1 + number FROM numbers(16)"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE reader4 (x UInt64) ORDER BY x
SETTINGS table_disk = true, prewarm_mark_cache = 0,
  disk = disk(
      readonly = true,
      name = 05832_reader4_${CLICKHOUSE_DATABASE},
      type = object_storage,
      object_storage_type = local,
      metadata_type = plain_rewritable,
      path = '${disk_path_4}')
"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader4 SETTINGS use_uncompressed_cache = 0"

holder_id="${CLICKHOUSE_DATABASE}_05832_holder"
${CLICKHOUSE_CLIENT} --query_id "$holder_id" --query "
SELECT x, sleepEachRow(2) FROM reader4
SETTINGS max_block_size = 1, max_threads = 1, use_uncompressed_cache = 0, use_columns_cache = 0 FORMAT Null" \
    > /dev/null 2>&1 &
holder_pid=$!
while clickhouse_test_time_left && kill -0 "$holder_pid" 2>/dev/null; do
    [[ $(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.processes WHERE query_id = '$holder_id' AND read_rows > 0") == 1 ]] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE writer4 SYNC"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader4_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "$(writer4_ddl 2)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer4 SELECT 100 + number FROM numbers(16)"
${CLICKHOUSE_CLIENT} --query "SYSTEM RESTART DISK 05832_reader4_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM reader4 WHERE x >= 108 SETTINGS use_uncompressed_cache = 0"

${CLICKHOUSE_CLIENT} --kill_throw_if_noop 0 --query "KILL QUERY WHERE query_id = '$holder_id' SYNC FORMAT Null"
wait $holder_pid

${CLICKHOUSE_CLIENT} --query "DROP TABLE reader4 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE writer4 SYNC"
