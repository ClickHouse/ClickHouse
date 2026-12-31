#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database, no-random-detach
# Tag no-random-detach: checks a hit in the in-memory deduplication cache, which is lost when the table is reattached
# no-parallel: enables a server-global failpoint on the deduplication-conflict path.
# no-shared-merge-tree: StorageSharedMergeTree has its own sink.
# no-replicated-database: the table is created with an explicit replica name.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A cache update that listed Keeper before the node was removed can publish after the resolution
# truncated the cache. The retry has to ask Keeper, or it finds the hash in the cache again and
# counts a repeat that nothing caused. The failpoint below leaves the hash in the cache instead.

SETTINGS="--async_insert 1 --wait_for_async_insert 1 --deduplicate_insert enable
    --async_insert_busy_timeout_min_ms 10 --async_insert_busy_timeout_max_ms 20
    --insert_keeper_fault_injection_probability 0 --insert_keeper_max_retries 0"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rmt_dedup_cache_keeps_vanished_hash"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_04956 SYNC"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_04956 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04956/t', 'r1') ORDER BY k"

$CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO t_04956 VALUES (1)"
# Deduplicated by Keeper, which schedules a cache update that loads the hash.
$CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO t_04956 VALUES (1)"

# Let that update finish, otherwise it may load the snapshot without the hash after the drop.
for _ in {1..600}; do
    pending=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.background_schedule_pool
        WHERE database = currentDatabase() AND table = 't_04956'
          AND log_name LIKE '%(AsyncBlockIDsCache)'
          AND (scheduled OR delayed OR executing)")
    [ "$pending" == "0" ] && break
    sleep 0.1
done

# Removes the hash from Keeper, not from the cache.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_04956 DROP PART 'all_0_0_0'"
$CLICKHOUSE_CLIENT -q "SELECT 'after drop part', count() FROM t_04956"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rmt_dedup_cache_keeps_vanished_hash"
$CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO t_04956 VALUES (1)"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rmt_dedup_cache_keeps_vanished_hash"

$CLICKHOUSE_CLIENT -q "SELECT 'after reinsert', count() FROM t_04956"

# The reinsert only tests the retry if the cache prefiltered it.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS part_log"
$CLICKHOUSE_CLIENT -q "
    SELECT 'cache hit observed', sum(ProfileEvents['AsyncInsertCacheHits']) > 0
    FROM system.part_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND database = currentDatabase() AND table = 't_04956'
      AND table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_04956')
      AND event_type = 'NewPart' AND error = 0"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_04956 SYNC"
