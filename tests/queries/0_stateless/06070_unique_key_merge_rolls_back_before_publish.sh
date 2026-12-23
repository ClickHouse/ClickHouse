#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a background merge that fails after carrying its bitmaps and registering its sources for removal,
# but before it publishes, leaves the sources as they were, and its retry merges them with the carried kills.
# Red if a source keeps the failed merge's removal lock (the retry never merges, or the server aborts on a second
# lock), or the carried kills are lost.
# no-fasttest: a UNIQUE KEY INSERT writes the dense-index SST, which needs RocksDB.
# no-parallel: the failpoint is server-wide.
# no-ordinary-database: a UNIQUE KEY write commits under a transaction, which needs an Atomic database.
# no-replicated-database, no-shared-merge-tree: UNIQUE KEY is plain MergeTree only.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_throw_before_publish" 2>/dev/null || true
}
trap cleanup EXIT

# A background merge of a DELETE marker and a data part, NOT the target: the marker's kills are carried.
# `Manual`: only the scheduled merge takes the parts.
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_merge_fail_carry SYNC"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE uk_merge_fail_carry (id UInt64, v String)
    ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual'"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_merge_fail_carry SELECT number, 'a' FROM numbers(0, 10)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_merge_fail_carry SELECT number, 'b' FROM numbers(100, 10)"
$CLICKHOUSE_CLIENT --query "DELETE FROM uk_merge_fail_carry WHERE id < 5"

source=$($CLICKHOUSE_CLIENT --query "
    SELECT name FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_merge_fail_carry' AND active AND min_block_number = 2")
marker=$($CLICKHOUSE_CLIENT --query "
    SELECT name FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_merge_fail_carry' AND active AND rows = 0")

since=$($CLICKHOUSE_CLIENT --query "SELECT now64(6)")
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_merge_throw_before_publish"
$CLICKHOUSE_CLIENT --max_execution_time 60 --query "SYSTEM SCHEDULE MERGE uk_merge_fail_carry PARTS '$source', '$marker'"
$CLICKHOUSE_CLIENT --max_execution_time 60 --query "SYSTEM SYNC MERGES uk_merge_fail_carry"

# The background merge failed once and was retried.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS text_log"
$CLICKHOUSE_CLIENT --query "
    SELECT 'merge_failed', count() > 0 FROM system.text_log
    WHERE event_date >= yesterday() AND event_time_microseconds >= '$since'
      AND logger_name = 'MergeTreeBackgroundExecutor'
      AND message LIKE '%Injected failure of a UNIQUE KEY merge before it publishes%'"
$CLICKHOUSE_CLIENT --query "
    SELECT 'carried_into_the_result', length(unique_key_bitmap_versions) FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_merge_fail_carry' AND active AND min_block_number = 2"
$CLICKHOUSE_CLIENT --query "SELECT 'survivors', groupArray(id) FROM (SELECT id FROM uk_merge_fail_carry ORDER BY id)"
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_merge_fail_carry SYNC"
