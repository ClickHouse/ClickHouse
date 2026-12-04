-- Verify V1 Join patch reading deduplicates PatchJoinCache::Entry pointers across
-- multiple ranges per bucket (including single-bucket MergeTreeSequentialSource in
-- APPLY PATCHES and multi-task reader reuse), preserves multi-version ordering, and
-- handles 0-match blocks inside [min_block, max_block].

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET insert_keeper_fault_injection_probability = 0.0;

DROP TABLE IF EXISTS t_v1_join_dedup SYNC;

CREATE TABLE t_v1_join_dedup (grp UInt32, id UInt64, v UInt64)
ENGINE = MergeTree
ORDER BY (grp, cityHash64(id))
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    patch_parts_version = 'v1',
    apply_patches_on_merge = 0,
    index_granularity = 64;

SYSTEM STOP MERGES t_v1_join_dedup;

INSERT INTO t_v1_join_dedup SELECT 0, number + 0, number FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 0, number + 256, number + 256 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 1, number + 512, number + 512 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 1, number + 768, number + 768 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 2, number + 1024, number + 1024 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 2, number + 1280, number + 1280 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 3, number + 1536, number + 1536 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 3, number + 1792, number + 1792 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 4, number + 2048, number + 2048 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 4, number + 2304, number + 2304 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 5, number + 2560, number + 2560 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 5, number + 2816, number + 2816 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 6, number + 3072, number + 3072 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 6, number + 3328, number + 3328 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 7, number + 3584, number + 3584 FROM numbers(256);
INSERT INTO t_v1_join_dedup SELECT 7, number + 3840, number + 3840 FROM numbers(256);

SYSTEM START MERGES t_v1_join_dedup;
OPTIMIZE TABLE t_v1_join_dedup FINAL;

-- Layer 3 overlapping updates across grp 0..5 (plus 1 row in grp 7 so grp 6 is a 0-match
-- range strictly inside [min_block, max_block]).
UPDATE t_v1_join_dedup SET v = v + 10 WHERE (grp < 6 AND id % 2 = 0) OR id = 4095 SETTINGS mutations_sync = 2;
UPDATE t_v1_join_dedup SET v = v + 100 WHERE grp < 6 AND id % 4 = 0 SETTINGS mutations_sync = 2;
UPDATE t_v1_join_dedup SET v = v + 1000 WHERE grp < 6 AND id % 8 = 0 SETTINGS mutations_sync = 2;

-- Merge with 1 extra row (apply_patches_on_merge = 0) so all V1 patch parts switch to Join mode.
INSERT INTO t_v1_join_dedup VALUES (8, 999999, 42);
OPTIMIZE TABLE t_v1_join_dedup FINAL;

-- Expected analytical result for cross-checking.
SELECT 'expected',
    count(),
    sum(v_exp),
    sum(cityHash64(grp, id, v_exp))
FROM
(
    SELECT
        intDiv(number, 512) AS grp,
        number AS id,
        number
            + if((intDiv(number, 512) < 6 AND number % 2 = 0) OR number = 4095, 10, 0)
            + if(intDiv(number, 512) < 6 AND number % 4 = 0, 100, 0)
            + if(intDiv(number, 512) < 6 AND number % 8 = 0, 1000, 0) AS v_exp
    FROM numbers(4096)
    UNION ALL
    SELECT 8 AS grp, 999999 AS id, 42 AS v_exp
);

-- Single-threaded, 1 bucket, R > num_buckets ranges.
SELECT 'select_t1_b1', count(), sum(v), sum(cityHash64(grp, id, v))
FROM t_v1_join_dedup
SETTINGS max_threads = 1, apply_patch_parts_join_cache_buckets = 1, merge_tree_min_read_task_size = 2, max_block_size = 64;

-- Single-threaded, 4 buckets, multiple ranges per bucket.
SELECT 'select_t1_b4', count(), sum(v), sum(cityHash64(grp, id, v))
FROM t_v1_join_dedup
SETTINGS max_threads = 1, apply_patch_parts_join_cache_buckets = 4, merge_tree_min_read_task_size = 2, max_block_size = 64;

-- Two threads with low concurrent-read thresholds enter MergeTreeReadPool (max_streams > 1)
-- and cut multiple consecutive tasks per stream, exercising reader reuse via
-- previous_task->releaseReaders() -> returned_entries.clear().
SELECT 'select_t2_b2_reuse', count(), sum(v), sum(cityHash64(grp, id, v))
FROM t_v1_join_dedup
SETTINGS
    max_threads = 2,
    apply_patch_parts_join_cache_buckets = 2,
    merge_tree_min_read_task_size = 2,
    merge_tree_min_rows_for_concurrent_read = 1,
    merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1,
    merge_tree_use_const_size_tasks_for_remote_reading = 1,
    max_block_size = 64;

-- Multi-threaded, 2 buckets, low concurrent-read thresholds forcing multiple concurrent tasks.
SELECT 'select_t4_b2', count(), sum(v), sum(cityHash64(grp, id, v))
FROM t_v1_join_dedup
SETTINGS
    max_threads = 4,
    apply_patch_parts_join_cache_buckets = 2,
    merge_tree_min_read_task_size = 2,
    merge_tree_min_rows_for_concurrent_read = 1,
    merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1,
    merge_tree_use_const_size_tasks_for_remote_reading = 1,
    max_block_size = 64;

-- Per-group verification including untouched grp = 6.
SELECT grp, count(), sum(v)
FROM t_v1_join_dedup
GROUP BY grp
ORDER BY grp
SETTINGS max_threads = 1, apply_patch_parts_join_cache_buckets = 1, merge_tree_min_read_task_size = 2, max_block_size = 64;

-- Materialize patches through MergeTreeSequentialSource (uses 1 bucket).
ALTER TABLE t_v1_join_dedup APPLY PATCHES SETTINGS mutations_sync = 2;

-- Reading with apply_patch_parts = 0 proves all 3 patch versions were materialized on disk.
SELECT 'after_apply_patches', count(), sum(v), sum(cityHash64(grp, id, v))
FROM t_v1_join_dedup
SETTINGS apply_patch_parts = 0;

SELECT grp, count(), sum(v)
FROM t_v1_join_dedup
GROUP BY grp
ORDER BY grp
SETTINGS apply_patch_parts = 0;

DROP TABLE t_v1_join_dedup SYNC;
