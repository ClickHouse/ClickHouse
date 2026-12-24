-- Random settings limits: merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=(0, 0)
-- A hash join built with the serial layout squashes small right-side chunks, as a parallel build does:
-- the single FillingRightJoinSide reads from a SimpleSquashingTransform. Results do not change.
-- With join_overflow_mode = 'break' a build keeps only its first block, whose size shows which squash target fired.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET min_joined_block_size_rows = 65409, min_joined_block_size_bytes = 524288;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_join_swap_table = 0, query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_algorithm = 'dpsub,greedy';
SET use_hash_table_stats_for_join_reordering = 0, collect_hash_table_stats_during_joins = 0;

SELECT 'inner';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT * FROM numbers(10) AS l INNER JOIN numbers(10) AS r ON l.number = r.number)
WHERE explain ILIKE '%FillingRightJoinSide%' OR explain ILIKE '%SimpleSquashingTransform%';

SELECT 'inner, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT * FROM numbers(10) AS l INNER JOIN numbers(10) AS r ON l.number = r.number
    SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0)
WHERE explain ILIKE '%FillingRightJoinSide%' OR explain ILIKE '%SimpleSquashingTransform%';

SELECT 'right side with totals';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT * FROM (SELECT number AS k FROM numbers(5)) AS l
    INNER JOIN (SELECT number % 3 AS k, count() AS c FROM numbers(10) GROUP BY k WITH TOTALS) AS r USING k)
WHERE explain ILIKE '%FillingRightJoinSide%' OR explain ILIKE '%SimpleSquashingTransform%';

SELECT k, c FROM (SELECT number AS k FROM numbers(5)) AS l
    INNER JOIN (SELECT number % 3 AS k, count() AS c FROM numbers(10) GROUP BY k WITH TOTALS) AS r USING k ORDER BY k;
SELECT k, c FROM (SELECT number AS k FROM numbers(5)) AS l
    INNER JOIN (SELECT number % 3 AS k, count() AS c FROM numbers(10) GROUP BY k WITH TOTALS) AS r USING k ORDER BY k
    SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

SELECT 'many small right chunks';
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l INNER JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k;
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l INNER JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l RIGHT JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k;
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l RIGHT JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l FULL JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k;
SELECT count(), sum(l.number), sum(r.k) FROM numbers(30000) AS l FULL JOIN (SELECT number * 3 AS k FROM numbers(20000) SETTINGS max_block_size = 7) AS r ON l.number = r.k SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

SELECT 'join_overflow_mode = break keeps the first added block';
-- 4-byte rows: the 8,192-row target fires first.
SELECT count() FROM (SELECT toUInt32(number) AS n FROM numbers(30000)) AS l
    INNER JOIN (SELECT toUInt32(number * 3) AS k FROM numbers(10000) SETTINGS max_block_size = 7) AS r ON l.n = r.k
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break';
-- 40-byte rows: the 64 KiB target fires first.
SELECT count(), max(r.p) FROM numbers(30000) AS l
    INNER JOIN (SELECT number * 3 AS k, toUInt256(number) AS p FROM numbers(10000) SETTINGS max_block_size = 7) AS r ON l.number = r.k
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break';
-- A constant right key with only the bytes target set: the row cap still bounds the block.
SELECT count() FROM numbers(10) AS l INNER JOIN (SELECT 1::UInt64 AS k FROM numbers(10000) SETTINGS max_block_size = 7) AS r ON l.number = r.k
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break', min_joined_block_size_rows = 0;
-- A wide constant right key: the maximum counts it at its materialized size, so each chunk is added alone.
SELECT count() FROM (SELECT if(number = 1, repeat('x', 40000), toString(number)) AS s FROM numbers(10)) AS l
    INNER JOIN (SELECT repeat('x', 40000) AS s FROM numbers(1000)) AS r ON l.s = r.s
    SETTINGS max_block_size = 7, max_rows_in_join = 1, join_overflow_mode = 'break';
-- A lazily replicated right column: each chunk passes as it is.
SELECT count(), max(r.s) FROM numbers(10) AS l
    INNER JOIN (SELECT k, s FROM (SELECT materialize('x') AS s, range(7) AS a FROM numbers(150)) ARRAY JOIN a AS k) AS r ON l.number = r.k
    SETTINGS max_block_size = 7, max_rows_in_join = 1, join_overflow_mode = 'break', enable_lazy_columns_replication = 1;
-- The ordinary rows buffered before a lazily replicated chunk are added before it.
SELECT count(), max(r.s) FROM numbers(150) AS l
    INNER JOIN (SELECT a.number AS k, a.s AS s FROM (SELECT number, materialize('x') AS s FROM numbers(150)) AS a
        INNER JOIN (SELECT arrayJoin(if(number < 14, [number], arrayWithConstant(7, number))) AS x FROM numbers(150)) AS b ON a.number = b.x) AS r
    ON l.number = r.k
    SETTINGS max_block_size = 7, max_joined_block_size_rows = 7, max_rows_in_join = 1, join_overflow_mode = 'break', enable_lazy_columns_replication = 1;
-- A sparse right column: each chunk passes as it is.
DROP TABLE IF EXISTS t_sparse_right;
CREATE TABLE t_sparse_right (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS ratio_of_defaults_for_sparse_serialization = 0, index_granularity = 7;
INSERT INTO t_sparse_right SELECT number, 0 FROM numbers(70);
SELECT count(), max(r.v) FROM numbers(70) AS l INNER JOIN t_sparse_right AS r ON l.number = r.k
    SETTINGS max_block_size = 7, max_rows_in_join = 1, join_overflow_mode = 'break';
DROP TABLE t_sparse_right;
-- A tuple with a sparse element: the chunk passes as it is too.
DROP TABLE IF EXISTS t_sparse_tuple_right;
CREATE TABLE t_sparse_tuple_right (k UInt64, t Tuple(a UInt64, b UInt64)) ENGINE = MergeTree ORDER BY k
    SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, index_granularity = 7;
INSERT INTO t_sparse_tuple_right SELECT number + 1, (0, number + 1) FROM numbers(70);
SELECT count(), max(r.t).1 FROM numbers(1, 70) AS l INNER JOIN t_sparse_tuple_right AS r ON l.number = r.k
    SETTINGS max_block_size = 7, max_rows_in_join = 1, join_overflow_mode = 'break';
DROP TABLE t_sparse_tuple_right;
SELECT count() FROM numbers(30000) AS l INNER JOIN (SELECT number * 3 AS k FROM numbers(10000) SETTINGS max_block_size = 7) AS r ON l.number = r.k
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
