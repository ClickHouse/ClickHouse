-- Tags: no-parallel, no-shared-merge-tree, no-parallel-replicas, no-fasttest
-- no-parallel: enables the server-global failpoints patch_parts_reverse_column_order and
--   mt_select_parts_to_mutate_no_free_threads, which holds the mutations of every table.
-- no-shared-merge-tree: needs SYSTEM SCHEDULE MERGE and the exact two-pair merge layout it asserts.
-- no-parallel-replicas: both merged parts must read the patch part through one shared read pool.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_pjc;

CREATE TABLE t_pjc (id UInt64, a UInt64, b UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    -- Patches must survive the merges to be applied in Join mode on SELECT.
    apply_patches_on_merge = 0,
    -- The v2 format is applied in MergeOnKey mode, which does not use the join cache.
    patch_parts_version = 'v1',
    -- A granule holds at most this many rows, so the 10000 rows of the shared patch
    -- part that the first merged part reads end inside a granule the second one does
    -- not read, and the other way round.
    index_granularity = 8192,
    -- Merge only the two pairs scheduled below, whatever the parts weigh.
    merge_selector_algorithm = 'Manual';

INSERT INTO t_pjc SELECT number, number, number FROM numbers(5000);
INSERT INTO t_pjc SELECT number + 5000, number, number FROM numbers(5000);
INSERT INTO t_pjc SELECT number + 10000, number, number FROM numbers(5000);
INSERT INTO t_pjc SELECT number + 15000, number, number FROM numbers(5000);

-- The narrow patch covers the first part only, so it is in the patch list of the first
-- merged part and not of the second, and the shared wide patch therefore has a
-- different index in the two lists.
UPDATE t_pjc SET a = a + 1 WHERE id < 5000;
UPDATE t_pjc SET b = b + 1 WHERE 1;

SYSTEM SCHEDULE MERGE t_pjc PARTS 'all_1_1_0', 'all_2_2_0';
SYSTEM SCHEDULE MERGE t_pjc PARTS 'all_3_3_0', 'all_4_4_0';
SYSTEM SYNC MERGES t_pjc;

SELECT name FROM system.parts
WHERE database = currentDatabase() AND table = 't_pjc' AND active AND NOT startsWith(partition_id, 'patch')
ORDER BY name;

-- Patch parts are read in the order of their partition ids, which embed a hash of the
-- updated columns. The index of the shared patch differs between the two merged parts
-- only while the narrow patch sorts first, so assert that instead of assuming it.
SELECT argMin(rows, partition_id) FROM system.parts
WHERE database = currentDatabase() AND table = 't_pjc' AND active AND startsWith(partition_id, 'patch');

-- The failpoint reverses the patch columns of odd-indexed patches, so the two merged
-- parts read the shared patch part with different column orders.
SYSTEM ENABLE FAILPOINT patch_parts_reverse_column_order;

-- One bucket puts every range of the shared patch part into one cache entry, and two streams read both
-- merged parts concurrently, so each of them adds its own blocks to it. With one stream they are read in
-- turn, the first reads every range the second needs, and a range is added once, so the two never meet.
SELECT sum(a), sum(b), count() FROM t_pjc
SETTINGS apply_patch_parts_join_cache_buckets = 1, merge_tree_min_read_task_size = 1,
    max_threads = 2,
    log_comment = '04991_decisive';

SYSTEM DISABLE FAILPOINT patch_parts_reverse_column_order;

SYSTEM FLUSH LOGS query_log;

-- Join mode was actually used: on `patch_parts_version = 'v2'` the sums are the same but this is 0.
SELECT ProfileEvents['PatchesJoinAppliedInAllReadTasks'] >= 2
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04991_decisive' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC
LIMIT 1;

SELECT sum(a), sum(b), count() FROM t_pjc;

DROP TABLE t_pjc;

-- The column set differs too: a mutation applied on the fly to one merged part makes its task also
-- read `tup` and `id`, while the task of the other merged part reads only `tup.x`.
DROP TABLE IF EXISTS t_pjc_set;

CREATE TABLE t_pjc_set (id UInt64, tup Tuple(x String, y String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    apply_patches_on_merge = 0,
    patch_parts_version = 'v1',
    index_granularity = 128,
    merge_selector_algorithm = 'Manual';

INSERT INTO t_pjc_set SELECT number, (toString(number), '') FROM numbers(1000);
INSERT INTO t_pjc_set SELECT number + 1000, (toString(number + 1000), '') FROM numbers(1000);

-- Keep the mutation pending. It covers only the two parts that exist when it is created.
SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
ALTER TABLE t_pjc_set UPDATE tup = ('m', 'm') WHERE id = 7 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';

INSERT INTO t_pjc_set SELECT number + 2000, (toString(number + 2000), '') FROM numbers(1000);
INSERT INTO t_pjc_set SELECT number + 3000, (toString(number + 3000), '') FROM numbers(1000);

UPDATE t_pjc_set SET tup = ('xtarget', 'w') WHERE id % 1000 >= 800;

SYSTEM SCHEDULE MERGE t_pjc_set PARTS 'all_1_1_0', 'all_2_2_0';
SYSTEM SCHEDULE MERGE t_pjc_set PARTS 'all_4_4_0', 'all_5_5_0';
SYSTEM SYNC MERGES t_pjc_set;

SELECT parts_to_do_names FROM system.mutations
WHERE database = currentDatabase() AND table = 't_pjc_set' AND NOT is_done;

SELECT count() FROM t_pjc_set WHERE tup.x = 'xtarget'
SETTINGS apply_mutations_on_fly = 1, apply_patch_parts_join_cache_buckets = 1, merge_tree_min_read_task_size = 1,
    max_threads = 2,
    log_comment = '04991_column_set';

SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;

SYSTEM FLUSH LOGS query_log;

-- Both merged parts read the patch part in Join mode, and the pending mutation was applied on the fly.
SELECT ProfileEvents['PatchesJoinAppliedInAllReadTasks'] >= 2, ProfileEvents['ReadTasksWithAppliedMutationsOnFly'] >= 1
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04991_column_set' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC
LIMIT 1;

DROP TABLE t_pjc_set;
