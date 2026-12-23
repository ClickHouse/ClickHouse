#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a background merge that retires bitmap holders without their target carries the kills.
#   1. one version: merging the DELETE marker away carries its kills and frees the marker
#   2. several versions: a merge carries every version its sources hold of the target as one file
#      a. a transaction reads the table, then other sessions overwrite its keys and merge the holders twice: each
#         merge result holds one file, and the transaction reads the same rows each time
#      b. after it commits, the sources are removed, one part per cleanup pass, so the first merge result goes
#         before its last sources, and a read has the latest value of each key once
#      c. the same rows after the table is detached and attached
# The manual merge selector is what picks the holders without the target.
# no-parallel: an outdated part is removed only once every running transaction on the server started
# after its removal, so another test's transaction holds the wait back.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./parts.lib
. "$CURDIR"/parts.lib
# shellcheck source=./transactions.lib
. "$CURDIR"/transactions.lib

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

# The name of table `$1`'s one active part matching `$2`.
part_where() {
    $CLICKHOUSE_CLIENT --query "
        SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active AND $2"
}

CLEANUP_SETTINGS="merge_selector_algorithm = 'Manual',
         min_bytes_for_wide_part = 0,
         old_parts_lifetime = 0,
         cleanup_delay_period = 1,
         max_cleanup_delay_period = 1,
         cleanup_delay_period_random_add = 0"

# 1. one version: red if a carried bitmap does not release the source that held it, or the carry
# itself is dropped (`marker_reclaimed` 0; the rows stay dead either way).
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_carry SYNC"

$CLICKHOUSE_CLIENT --query "
CREATE TABLE uk_carry (id UInt64, v String)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id)
SETTINGS $CLEANUP_SETTINGS"

# The first part is the target; the second gives the merge a second source.
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_carry SELECT number, 'a' FROM numbers(0, 10)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_carry SELECT number, 'b' FROM numbers(100, 10)"
$CLICKHOUSE_CLIENT --query "DELETE FROM uk_carry WHERE id < 5"

target=$(part_where uk_carry "min_block_number = (SELECT min(min_block_number) FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_carry' AND active)")
source=$(part_where uk_carry "rows > 0 AND name != '$target'")
marker=$(part_where uk_carry "rows = 0")

$CLICKHOUSE_CLIENT --query "
    SELECT 'held_by_the_marker', arrayMap(x -> replaceAll(x, '$target', 'target'), unique_key_bitmap_versions)
    FROM system.parts WHERE database = currentDatabase() AND table = 'uk_carry' AND active AND name = '$marker'"

# The marker and one data part, NOT the target.
$CLICKHOUSE_CLIENT --max_execution_time 60 --query "
    SYSTEM SCHEDULE MERGE uk_carry PARTS '$source', '$marker'"
$CLICKHOUSE_CLIENT --max_execution_time 60 --query "SYSTEM SYNC MERGES uk_carry"

$CLICKHOUSE_CLIENT --query "
    SELECT 'carried_into_the_result',
           arrayMap(x -> replaceAll(replaceRegexpOne(x, '^[0-9]+_for_', 'csn_for_'), '$target', 'target'), unique_key_bitmap_versions)
    FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_carry' AND active AND rows > 0 AND name != '$target'"

$CLICKHOUSE_CLIENT --query "
    SELECT 'target_untouched', unique_key_bitmap_versions FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_carry' AND active AND name = '$target'"

reclaimed=0
wait_for_delete_empty_parts uk_carry "$CLICKHOUSE_DATABASE" 120 \
    && wait_for_delete_inactive_parts uk_carry "$CLICKHOUSE_DATABASE" 120 && reclaimed=1
echo -e "marker_reclaimed\t$reclaimed"

$CLICKHOUSE_CLIENT --query "
    SELECT 'survivors', groupArray(id) FROM (SELECT id FROM uk_carry ORDER BY id)"

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_carry SYNC"

# Merges every active part but the target `$1` into one, and prints how many bitmap files the result holds.
merge_holders() {
    local holders
    holders=$($CLICKHOUSE_CLIENT --query "
        SELECT arrayStringConcat(groupArray(concat('''', name, '''')), ', ') FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_union' AND active AND name != '$1' FORMAT TSVRaw")
    $CLICKHOUSE_CLIENT --max_execution_time 60 --query "SYSTEM SCHEDULE MERGE uk_union PARTS $holders"
    $CLICKHOUSE_CLIENT --max_execution_time 60 --query "SYSTEM SYNC MERGES uk_union"
    echo "bitmap_files $($CLICKHOUSE_CLIENT --query "
        SELECT length(unique_key_bitmap_versions) FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_union' AND active AND name != '$1'")"
}

ROWS="SELECT count(), uniqExact(k), sum(v), groupArray((k, v)) FROM (SELECT k, v FROM uk_union ORDER BY k)"

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_union SYNC"
$CLICKHOUSE_CLIENT --query "
CREATE TABLE uk_union (k UInt64, v UInt64)
ENGINE = MergeTree
UNIQUE KEY (k)
ORDER BY (k)
SETTINGS merge_selector_algorithm = 'Manual',
         old_parts_lifetime = 0,
         simultaneous_parts_removal_limit = 1,
         cleanup_delay_period = 1,
         max_cleanup_delay_period = 1,
         cleanup_delay_period_random_add = 0"

# The first part is the target; every later part overwrites some of its keys.
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 0 FROM numbers(10)"
target=$($CLICKHOUSE_CLIENT --query "
    SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'uk_union' AND active")
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 1 FROM numbers(0, 2)"

# 2a. red if a merge writes a file per version (`bitmap_files` 3, then 4), or if the transaction's rows change: it
# takes the merged file, which has versions newer than its snapshot, or the sources it reads are removed.
tx 1 "BEGIN TRANSACTION"
tx 1 "$ROWS"

$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 2 FROM numbers(2, 2)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 3 FROM numbers(4, 2)"
merge_holders "$target"
tx 1 "$ROWS"

# One more version of the target, and kills of the first merge's rows.
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 4 FROM numbers(6, 2)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_union SELECT number, 5 FROM numbers(0, 3)"
merge_holders "$target"
tx 1 "$ROWS"

tx 1 "COMMIT"

# 2b. red if the one file does not release the sources, or releases a source only to the merge that removed it
# (`sources_removed` 0 both ways: the first merge result sorts before its last sources and a pass takes one part,
# so they are left to the second merge result), or the file loses a version of theirs (`count` above `uniqExact`).
reclaimed=0
wait_for_delete_inactive_parts uk_union "$CLICKHOUSE_DATABASE" 60 && reclaimed=1
echo "sources_removed $reclaimed"

$CLICKHOUSE_CLIENT --query "$ROWS"

# 2c. red if a part loaded with one file for the target, its sources removed, does not have every version (the rows of
# step 2b change).
$CLICKHOUSE_CLIENT --query "DETACH TABLE uk_union"
$CLICKHOUSE_CLIENT --query "ATTACH TABLE uk_union"
$CLICKHOUSE_CLIENT --query "$ROWS"

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_union SYNC"
