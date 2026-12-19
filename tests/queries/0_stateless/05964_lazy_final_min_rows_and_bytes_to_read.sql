-- Tags: no-random-settings, no-random-merge-tree-settings

-- Lazy FINAL is applied only if the read after index analysis has at least `min_rows_to_read_for_lazy_final` rows
-- or at least `min_bytes_to_read_for_lazy_final` bytes: for a small read, normal FINAL is fast and the set of keys
-- is not built.

SET enable_analyzer = 1;
SET optimize_move_to_prewhere = 0;
SET query_plan_optimize_lazy_final = 1;
SET min_filtered_ratio_for_lazy_final = 0;

DROP TABLE IF EXISTS t_lazy_final_min_bytes;

CREATE TABLE t_lazy_final_min_bytes (key UInt64, ver UInt64, tag UInt8, payload String)
ENGINE = ReplacingMergeTree(ver) ORDER BY key SETTINGS index_granularity = 128;
SYSTEM STOP MERGES t_lazy_final_min_bytes;

-- 110000 rows and about 13 MB of uncompressed data in two parts.
INSERT INTO t_lazy_final_min_bytes SELECT number, 1, number % 1000 = 1, repeat('a', 100) FROM numbers(100000);
INSERT INTO t_lazy_final_min_bytes SELECT number * 10, 2, 0, repeat('b', 100) FROM numbers(10000);

SELECT 'default minimums, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'no minimum of bytes, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_bytes_to_read_for_lazy_final = 0) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'no minimum of rows, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_rows_to_read_for_lazy_final = 0) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'enough rows, not enough bytes, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_rows_to_read_for_lazy_final = 1000, min_bytes_to_read_for_lazy_final = 100000000) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'enough bytes, not enough rows, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_rows_to_read_for_lazy_final = 100000000, min_bytes_to_read_for_lazy_final = 1000000) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'not enough rows and bytes, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_rows_to_read_for_lazy_final = 100000000, min_bytes_to_read_for_lazy_final = 100000000) WHERE explain LIKE '%LazyReadReplacingFinal%';
-- The limits are for the ranges that the primary key selects, not for the table.
SELECT 'read made smaller by the primary key, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_min_bytes FINAL WHERE key < 1000 AND tag = 1 SETTINGS min_rows_to_read_for_lazy_final = 10000, min_bytes_to_read_for_lazy_final = 1000000) WHERE explain LIKE '%LazyReadReplacingFinal%';

SELECT 'results';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_min_bytes FINAL WHERE tag = 1;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_min_bytes FINAL WHERE tag = 1 SETTINGS min_bytes_to_read_for_lazy_final = 0;

DROP TABLE t_lazy_final_min_bytes;

-- A part of the table does not intersect with the other parts, and the intersecting parts are a small read.
-- The rows of the non-intersecting part must stay in the result.
SELECT 'non-intersecting part and a small read of the intersecting parts';
DROP TABLE IF EXISTS t_lazy_final_min_bytes_split;
CREATE TABLE t_lazy_final_min_bytes_split (k UInt64, ver UInt64, flag UInt8)
ENGINE = ReplacingMergeTree(ver) ORDER BY k SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_lazy_final_min_bytes_split;
INSERT INTO t_lazy_final_min_bytes_split VALUES (1, 1, 1), (2, 1, 1);
INSERT INTO t_lazy_final_min_bytes_split VALUES (1, 2, 1), (2, 2, 1);
INSERT INTO t_lazy_final_min_bytes_split VALUES (100, 1, 1), (101, 1, 1);
SELECT arraySort(groupArray(k)) FROM t_lazy_final_min_bytes_split FINAL WHERE flag = 1 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT arraySort(groupArray(k)) FROM t_lazy_final_min_bytes_split FINAL WHERE flag = 1;
SELECT arraySort(groupArray(k)) FROM t_lazy_final_min_bytes_split FINAL WHERE flag = 1 SETTINGS min_bytes_to_read_for_lazy_final = 0;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_min_bytes_split FINAL WHERE flag = 1) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_min_bytes_split FINAL WHERE flag = 1 SETTINGS min_bytes_to_read_for_lazy_final = 0) WHERE explain LIKE '%LazyReadReplacingFinal%';
DROP TABLE t_lazy_final_min_bytes_split;
