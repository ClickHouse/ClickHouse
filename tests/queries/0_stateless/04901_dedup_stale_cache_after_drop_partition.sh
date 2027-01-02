#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test checks the cache of the deduplication hashes of `ReplicatedMergeTree`
# no-shared-merge-tree: StorageSharedMergeTree has its own sink.
# no-replicated-database: extra replicas perturb the two-replica setup.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --async_insert 1 --wait_for_async_insert 1 --async_insert_deduplicate 1
    --async_insert_busy_timeout_min_ms 10 --async_insert_busy_timeout_max_ms 20"

# A deduplicated insert schedules the cache update that loads its hash. It has to finish before the
# hash is removed from Keeper, otherwise it may load the snapshot without the hash.
wait_for_cache_update()
{
    for _ in {1..600}; do
        pending=$($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM system.background_schedule_pool
            WHERE database = currentDatabase() AND table = '$1'
              AND log_name LIKE '%(AsyncBlockIDsCache)'
              AND (scheduled OR delayed OR executing)")
        [ "$pending" == "0" ] && break
        sleep 0.1
    done
}

$CLIENT -q "
DROP TABLE IF EXISTS t_04901_r1 SYNC;
DROP TABLE IF EXISTS t_04901_r2 SYNC;

CREATE TABLE t_04901_r1 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04901/t', 'r1') ORDER BY k;
CREATE TABLE t_04901_r2 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04901/t', 'r2') ORDER BY k;

-- Registers the deduplication hash in Keeper.
INSERT INTO t_04901_r2 VALUES (1);
SYSTEM SYNC REPLICA t_04901_r1;

-- Deduplicated normally, which populates r2's deduplication hash cache.
INSERT INTO t_04901_r2 VALUES (1);"

wait_for_cache_update t_04901_r2

$CLIENT -q "
-- Removes the hash from Keeper; only r1 invalidates its own cache.
ALTER TABLE t_04901_r1 DROP PARTITION tuple() SETTINGS alter_sync = 2;
SYSTEM SYNC REPLICA t_04901_r2;

SELECT 'after drop', count() FROM t_04901_r2;

-- The prior copy was dropped, so this insert must land.
INSERT INTO t_04901_r2 VALUES (1);
SYSTEM SYNC REPLICA t_04901_r1;

SELECT 'after reinsert r2', count() FROM t_04901_r2;
SELECT 'after reinsert r1', count() FROM t_04901_r1;

-- The row counts above only test the bug if the last insert really was prefiltered by the stale
-- cache, and the cache refresh that arms it is asynchronous. Assert the hit happened on the insert
-- that landed (error = 0), so an earlier deduplicated insert cannot satisfy this on its behalf.
SYSTEM FLUSH LOGS part_log;
SELECT 'cache hit observed', sum(ProfileEvents['AsyncInsertCacheHits']) > 0
FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
  AND database = currentDatabase() AND table = 't_04901_r2'
  AND table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_04901_r2')
  AND event_type = 'NewPart' AND error = 0;

DROP TABLE t_04901_r1 SYNC;
DROP TABLE t_04901_r2 SYNC;"

# DROP PART and DETACH PART remove the hash from Keeper without invalidating the cache on any
# replica, so one replica is enough to reach the same state (#120904).
# A retried insert or a merge would change the part names below.
CLIENT="$CLIENT --insert_keeper_fault_injection_probability 0"

$CLIENT -q "
DROP TABLE IF EXISTS t_04901_drop_part SYNC;
DROP TABLE IF EXISTS t_04901_detach_part SYNC;

CREATE TABLE t_04901_drop_part (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04901/dp', 'r1') ORDER BY k;
CREATE TABLE t_04901_detach_part (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/04901/det', 'r1') ORDER BY k;

SYSTEM STOP MERGES t_04901_drop_part;
SYSTEM STOP MERGES t_04901_detach_part;

INSERT INTO t_04901_drop_part VALUES (1);
INSERT INTO t_04901_drop_part VALUES (1);"

wait_for_cache_update t_04901_drop_part

$CLIENT -q "
ALTER TABLE t_04901_drop_part DROP PART 'all_0_0_0';
SELECT 'after drop part', count() FROM t_04901_drop_part;
INSERT INTO t_04901_drop_part VALUES (1);
SELECT 'after reinsert drop part', count() FROM t_04901_drop_part;

INSERT INTO t_04901_detach_part VALUES (1);
INSERT INTO t_04901_detach_part VALUES (1);"

wait_for_cache_update t_04901_detach_part

$CLIENT -q "
ALTER TABLE t_04901_detach_part DETACH PART 'all_0_0_0';
SELECT 'after detach part', count() FROM t_04901_detach_part;
INSERT INTO t_04901_detach_part VALUES (1);
SELECT 'after reinsert detach part', count() FROM t_04901_detach_part;

SYSTEM FLUSH LOGS part_log;
SELECT 'cache hit observed', table, sum(ProfileEvents['AsyncInsertCacheHits']) > 0
FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
  AND database = currentDatabase() AND table IN ('t_04901_drop_part', 't_04901_detach_part')
  AND table_uuid IN (SELECT uuid FROM system.tables WHERE database = currentDatabase()
                     AND name IN ('t_04901_drop_part', 't_04901_detach_part'))
  AND event_type = 'NewPart' AND error = 0
GROUP BY table ORDER BY table;

DROP TABLE t_04901_drop_part SYNC;
DROP TABLE t_04901_detach_part SYNC;"
