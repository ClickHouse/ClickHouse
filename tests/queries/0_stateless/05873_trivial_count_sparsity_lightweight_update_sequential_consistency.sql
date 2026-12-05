-- Tags: zookeeper

-- With `select_sequential_consistency`, a query that is a part of a lightweight update reads the parts up to the quorum
-- boundary, clamped by the block numbers that the update allocated. The update allocates block numbers only in
-- the partitions that it affects, and the other partitions are still read. The trivial `count()` rewrite of
-- `optimize_trivial_count_with_sparsity_filter` must count the defaults of the same parts as the row scan reads.

-- Each combination of settings uses a fresh table: a patch part left by an earlier update disables the rewrite
-- for the whole table, so a shared table would not exercise the rewrite in the later updates.
-- The test compares the value written with the rewrite to the value written by the row scan, instead of
-- the count itself: how many partitions the update reads depends on the engine (`SharedMergeTree` reads
-- only the partition with the allocated block numbers even with `select_sequential_consistency`).

SET enable_lightweight_update = 1, enable_analyzer = 1, enable_parallel_replicas = 0, make_distributed_plan = 0;
SET optimize_trivial_count_query = 1;

-- With `select_sequential_consistency`, the partitions without the allocated block numbers are read up to the quorum boundary.
DROP TABLE IF EXISTS t_sparsity_lwu_sequential_1 SYNC;
CREATE TABLE t_sparsity_lwu_sequential_1 (p UInt64, x UInt64, y UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_sparsity_lwu_sequential_1', 'r1')
PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;
SYSTEM STOP MERGES t_sparsity_lwu_sequential_1;

INSERT INTO t_sparsity_lwu_sequential_1 VALUES (1, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_1 VALUES (2, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_1 VALUES (3, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_1 VALUES (4, 0, 0);

UPDATE t_sparsity_lwu_sequential_1 SET y = (SELECT count() FROM t_sparsity_lwu_sequential_1 WHERE x = 0)
IN PARTITION 1 WHERE p = 1
SETTINGS select_sequential_consistency = 1, optimize_trivial_count_with_sparsity_filter = 0;


DROP TABLE IF EXISTS t_sparsity_lwu_sequential_2 SYNC;
CREATE TABLE t_sparsity_lwu_sequential_2 (p UInt64, x UInt64, y UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_sparsity_lwu_sequential_2', 'r1')
PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;
SYSTEM STOP MERGES t_sparsity_lwu_sequential_2;

INSERT INTO t_sparsity_lwu_sequential_2 VALUES (1, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_2 VALUES (2, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_2 VALUES (3, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_2 VALUES (4, 0, 0);

-- The subquery is eligible for the rewrite before the update.
SELECT count() FROM (
    EXPLAIN SELECT count() FROM t_sparsity_lwu_sequential_2 WHERE x = 0
    SETTINGS select_sequential_consistency = 1, optimize_trivial_count_with_sparsity_filter = 1)
WHERE explain LIKE '%Optimized trivial count with sparsity filter%';

UPDATE t_sparsity_lwu_sequential_2 SET y = (SELECT count() FROM t_sparsity_lwu_sequential_2 WHERE x = 0)
IN PARTITION 2 WHERE p = 2
SETTINGS select_sequential_consistency = 1, optimize_trivial_count_with_sparsity_filter = 1;


-- Without `select_sequential_consistency`, only the partitions with the allocated block numbers are read.
DROP TABLE IF EXISTS t_sparsity_lwu_sequential_3 SYNC;
CREATE TABLE t_sparsity_lwu_sequential_3 (p UInt64, x UInt64, y UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_sparsity_lwu_sequential_3', 'r1')
PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;
SYSTEM STOP MERGES t_sparsity_lwu_sequential_3;

INSERT INTO t_sparsity_lwu_sequential_3 VALUES (1, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_3 VALUES (2, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_3 VALUES (3, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_3 VALUES (4, 0, 0);

UPDATE t_sparsity_lwu_sequential_3 SET y = (SELECT count() FROM t_sparsity_lwu_sequential_3 WHERE x = 0)
IN PARTITION 3 WHERE p = 3
SETTINGS select_sequential_consistency = 0, optimize_trivial_count_with_sparsity_filter = 0;


DROP TABLE IF EXISTS t_sparsity_lwu_sequential_4 SYNC;
CREATE TABLE t_sparsity_lwu_sequential_4 (p UInt64, x UInt64, y UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_sparsity_lwu_sequential_4', 'r1')
PARTITION BY p ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
    ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;
SYSTEM STOP MERGES t_sparsity_lwu_sequential_4;

INSERT INTO t_sparsity_lwu_sequential_4 VALUES (1, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_4 VALUES (2, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_4 VALUES (3, 0, 0);
INSERT INTO t_sparsity_lwu_sequential_4 VALUES (4, 0, 0);

-- The subquery is eligible for the rewrite before the update.
SELECT count() FROM (
    EXPLAIN SELECT count() FROM t_sparsity_lwu_sequential_4 WHERE x = 0
    SETTINGS select_sequential_consistency = 0, optimize_trivial_count_with_sparsity_filter = 1)
WHERE explain LIKE '%Optimized trivial count with sparsity filter%';

UPDATE t_sparsity_lwu_sequential_4 SET y = (SELECT count() FROM t_sparsity_lwu_sequential_4 WHERE x = 0)
IN PARTITION 4 WHERE p = 4
SETTINGS select_sequential_consistency = 0, optimize_trivial_count_with_sparsity_filter = 1;

SELECT 1 AS sequential_consistency,
    (SELECT y FROM t_sparsity_lwu_sequential_2 WHERE p = 2) = (SELECT y FROM t_sparsity_lwu_sequential_1 WHERE p = 1) AS rewrite_matches_scan;
SELECT 0 AS sequential_consistency,
    (SELECT y FROM t_sparsity_lwu_sequential_4 WHERE p = 4) = (SELECT y FROM t_sparsity_lwu_sequential_3 WHERE p = 3) AS rewrite_matches_scan;

DROP TABLE t_sparsity_lwu_sequential_1 SYNC;
DROP TABLE t_sparsity_lwu_sequential_2 SYNC;
DROP TABLE t_sparsity_lwu_sequential_3 SYNC;
DROP TABLE t_sparsity_lwu_sequential_4 SYNC;
