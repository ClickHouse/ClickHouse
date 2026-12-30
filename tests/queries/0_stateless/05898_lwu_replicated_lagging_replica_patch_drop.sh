#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-catalog, no-shared-merge-tree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A lagging replica must not deadlock on DROP_PART (patch) / MUTATE_PART / GET_PART (patch).

for r in 1 2; do
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS t_r$r SYNC;
        CREATE TABLE t_r$r (part_key Int64, id Int64, val Int64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_patch_drop', 'r$r')
        PARTITION BY part_key ORDER BY (part_key, id)
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
            cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
            old_parts_lifetime = 1, min_bytes_for_wide_part = 0"
done

$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    INSERT INTO t_r1 VALUES (1, 1, 10), (2, 2, 20);
    SYSTEM SYNC REPLICA t_r2 STRICT;
    SYSTEM STOP REPLICATION QUEUES t_r2;
    UPDATE t_r1 SET val = 25 WHERE id = 2 SETTINGS enable_lightweight_update = 1;
    ALTER TABLE t_r1 APPLY PATCHES IN PARTITION 2 SETTINGS mutations_sync = 1;
    -- Without partition pruning (CI may inject it) each mutation would also queue a MUTATE_PART for the other partition.
    ALTER TABLE t_r1 UPDATE val = 15 WHERE part_key = 1 SETTINGS mutations_sync = 1, optimize_mutations_with_partition_pruning = 1;
"

# Wait until t_r1 drops the applied patch part and t_r2 pulls that DROP_PART into its stopped queue.
for _ in {1..120}; do
    pulled=$($CLICKHOUSE_CLIENT --query "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2' AND type = 'DROP_PART'")
    [[ $pulled == 1 ]] && break
    sleep 0.5
done
echo "$pulled"

# The next mutation of partition 2 can only run on t_r2: its source part there will already contain the update.
$CLICKHOUSE_CLIENT --query "
    SYSTEM STOP REPLICATION QUEUES t_r1;
    ALTER TABLE t_r1 UPDATE val = val + 1 WHERE part_key = 2 SETTINGS mutations_sync = 0, optimize_mutations_with_partition_pruning = 1;
"
for _ in {1..120}; do
    queued=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2' AND type = 'MUTATE_PART' AND startsWith(new_part_name, '2_')")
    [[ $queued == 2 ]] && break
    sleep 0.5
done
echo "$queued"

$CLICKHOUSE_CLIENT --query "SYSTEM START REPLICATION QUEUES t_r2"
$CLICKHOUSE_CLIENT --receive_timeout 60 --query "SYSTEM SYNC REPLICA t_r2 STRICT"

$CLICKHOUSE_CLIENT --query "
    SELECT * FROM t_r2 ORDER BY part_key;
    SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2';
    SYSTEM FLUSH LOGS part_log;
    -- partition 1 is mutated locally; in partition 2 the patched part is fetched (t_r2 never had the patch) and the next mutation runs on it
    SELECT partition_id, event_type, has(merged_from, partition_id || '_0_0_0') FROM system.part_log
    WHERE database = currentDatabase() AND table = 't_r2' AND error = 0 AND event_type IN ('MutatePart', 'DownloadPart')
        AND part_name NOT IN ('1_0_0_0', '2_0_0_0')
    ORDER BY partition_id, event_time_microseconds;
    SELECT count() FROM system.part_log
    WHERE database = currentDatabase() AND table = 't_r2' AND event_type = 'MutatePart' AND has(merged_from, '2_0_0_0');
    SYSTEM START REPLICATION QUEUES t_r1;
    DROP TABLE t_r1 SYNC;
    DROP TABLE t_r2 SYNC;
"

# The same for a table with a column named like a patch part virtual column: its existing patches are still applied.
# Pinned to patch_parts_version = 'v2': reading a 'v1' patch part fails in a table with a _part column.
for r in 1 2; do
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS t_c$r SYNC;
        CREATE TABLE t_c$r (k Int64, v Int64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_patch_drop_reserved', 'r$r') ORDER BY k
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
            cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
            old_parts_lifetime = 1, min_bytes_for_wide_part = 0"
done

$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    SET allow_reserved_column_names = 1;
    INSERT INTO t_c1 VALUES (1, 10);
    SYSTEM SYNC REPLICA t_c2 STRICT;
    SYSTEM STOP FETCHES t_c2;
    SYSTEM STOP MERGES t_c2;
    UPDATE t_c1 SET v = 25 WHERE k = 1 SETTINGS enable_lightweight_update = 1;
    ALTER TABLE t_c1 ADD COLUMN _part UInt64 DEFAULT 42 SETTINGS alter_sync = 2;
    ALTER TABLE t_c1 APPLY PATCHES SETTINGS mutations_sync = 1;
"

for _ in {1..120}; do
    pulled=$($CLICKHOUSE_CLIENT --query "SELECT count() > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_c2' AND type = 'DROP_PART'")
    [[ $pulled == 1 ]] && break
    sleep 0.5
done
echo "$pulled"

$CLICKHOUSE_CLIENT --query "SYSTEM START FETCHES t_c2; SYSTEM START MERGES t_c2;"
$CLICKHOUSE_CLIENT --receive_timeout 60 --query "SYSTEM SYNC REPLICA t_c2 STRICT"

$CLICKHOUSE_CLIENT --query "
    SELECT k, v FROM t_c2 ORDER BY k;
    SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_c2';
    SYSTEM FLUSH LOGS part_log;
    -- the patched part is fetched, never mutated locally without the patch
    SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = 't_c2' AND event_type = 'MutatePart';
    DROP TABLE t_c1 SYNC;
    DROP TABLE t_c2 SYNC;
"
