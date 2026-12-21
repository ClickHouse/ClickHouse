#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a vertical merge skips the snapshot-dead rows in every gathered column, also of an entirely dead source and of a single source, applies a late kill, and indexes the right rows.
# Red if a gathered column keeps the snapshot-dead rows: it shifts against `s` (4-row blocks, so the gathering spans blocks); or if `rewriteRowsSources` writes no skip entries at the end of input: the all-dead source's merge into `1_1_2_1` aborts ("rows_sources ... ends at row ...").
# no-parallel: `unique_key_merge_pause_before_commit` is server-wide.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Disable force_primary_key_reverse_order: asserts physical row order via `_part_offset`
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit" 2>/dev/null || true
}
trap cleanup EXIT

# A run that stopped while the merge was paused leaves the fail point enabled.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit"

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_vertical SYNC"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_vertical_edge SYNC"

# The UNIQUE KEY is not the ORDER BY prefix, so `id` and the other columns are all gathered.
# Full part storage pinned: a merge into a Packed part is always horizontal.
$CLICKHOUSE_CLIENT --query "
CREATE TABLE uk_vertical (id UInt64, s UInt64, a String, b UInt32, c Float64, d Array(UInt8))
ENGINE = MergeTree ORDER BY s UNIQUE KEY (id)
SETTINGS merge_selector_algorithm = 'Manual', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
         enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1,
         vertical_merge_algorithm_min_columns_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0,
         merge_max_block_size = 4, ratio_of_defaults_for_sparse_serialization = 1"

# Two interleaved sources: `s` even in the first, odd in the second.
$CLICKHOUSE_CLIENT --query "
INSERT INTO uk_vertical SELECT number, number * 2, 'a' || toString(number), number, number / 2, [number] FROM numbers(10)"
$CLICKHOUSE_CLIENT --query "
INSERT INTO uk_vertical SELECT 100 + number, number * 2 + 1, 'b' || toString(number), 100 + number, number / 4, [number, 1] FROM numbers(10)"
# Overwrites 2 and 5 in the first source and 103 in the second: dead at the merge's snapshot.
$CLICKHOUSE_CLIENT --query "
INSERT INTO uk_vertical VALUES (2, 100, 'new2', 2000, 0.5, [2]), (5, 101, 'new5', 5000, 0.5, [5]), (103, 102, 'new103', 1030, 0.5, [3])"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_merge_pause_before_commit"
$CLICKHOUSE_CLIENT --query "SYSTEM SCHEDULE MERGE uk_vertical PARTS 'all_1_1_0', 'all_2_2_0', 'all_3_3_0'"
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "SYSTEM WAIT FAILPOINT unique_key_merge_pause_before_commit PAUSE"

# Late kill: red if a row killed during the merge stays live in the result.
$CLICKHOUSE_CLIENT --query "DELETE FROM uk_vertical WHERE id IN (7, 106)"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit"
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "SYSTEM SYNC MERGES uk_vertical"

$CLICKHOUSE_CLIENT --query "SELECT 'row', _part_offset, id, s, a, b, c, d FROM uk_vertical ORDER BY s"

# Merged index: red if an overwrite of a key that follows a snapshot-dead row kills another row.
$CLICKHOUSE_CLIENT --query "
INSERT INTO uk_vertical VALUES (6, 200, 'over6', 6000, 0.5, [6]), (104, 201, 'over104', 1040, 0.5, [4])"
$CLICKHOUSE_CLIENT --query "SELECT 'overwrite', id, a FROM uk_vertical WHERE id IN (4, 6, 8, 102, 104, 105) ORDER BY id, a"
$CLICKHOUSE_CLIENT --query "SELECT 'overwrite_count', count(), countDistinct(id) FROM uk_vertical" # 18 18

# Partition 1 merges an entirely dead source with a live one, partition 2 a single source with dead rows.
$CLICKHOUSE_CLIENT --query "
CREATE TABLE uk_vertical_edge (p UInt8, id UInt64, s UInt64, a String)
ENGINE = MergeTree PARTITION BY p ORDER BY s UNIQUE KEY (id)
SETTINGS merge_selector_algorithm = 'Manual', min_bytes_for_wide_part = 0,
         enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1,
         vertical_merge_algorithm_min_columns_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0,
         merge_max_block_size = 4"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_vertical_edge SELECT 1, number, number * 2, 'a' || toString(number) FROM numbers(6)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_vertical_edge SELECT 1, 100 + number, number * 2 + 1, 'b' || toString(number) FROM numbers(6)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_vertical_edge SELECT 2, 200 + number, number, 'c' || toString(number) FROM numbers(10)"
$CLICKHOUSE_CLIENT --query "DELETE FROM uk_vertical_edge WHERE id < 6 OR id IN (201, 202, 205)"
$CLICKHOUSE_CLIENT --query "SYSTEM SCHEDULE MERGE uk_vertical_edge PARTS '1_1_1_0', '1_2_2_0'"
$CLICKHOUSE_CLIENT --query "SYSTEM SCHEDULE MERGE uk_vertical_edge PARTS '2_3_3_0'"
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "SYSTEM SYNC MERGES uk_vertical_edge"
$CLICKHOUSE_CLIENT --query "SELECT 'edge', _part, _part_offset, id, s, a FROM uk_vertical_edge ORDER BY p, s"

# The merge logs its part after the commit SYNC MERGES waits for; the drop waits for the whole merge task.
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_vertical SYNC"
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_vertical_edge SYNC"

# Algorithm: red if a UNIQUE KEY merge stops choosing the vertical algorithm.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"
$CLICKHOUSE_CLIENT --query "
SELECT 'algorithm', merge_algorithm, rows FROM system.part_log
WHERE database = currentDatabase() AND table IN ('uk_vertical', 'uk_vertical_edge') AND event_type = 'MergeParts'
ORDER BY table, part_name"
