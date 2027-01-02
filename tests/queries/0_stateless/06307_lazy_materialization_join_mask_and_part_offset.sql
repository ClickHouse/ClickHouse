-- Lazy materialization rebuilds the read of a join side so that a column the query neither sorts nor filters by is
-- read only for the rows that survive the LIMIT: see the description of `query_plan_lazy_materialization_for_join`
-- in src/Core/Settings.cpp ("Takes effect only if `query_plan_optimize_lazy_materialization` is enabled"). The
-- rebuilt read carries a row index made from the MergeTree virtual columns `_part_offset` and
-- `_part_starting_offset`, and a side the rebuild cannot read lazily is masked instead: it keeps a row index but
-- reads no column lazily. Every query is checked twice: the plan shows the rebuilt reads only with the setting on,
-- and the rows have to be the same with the setting on and off, because the rebuild must not change the result.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 100;
SET query_plan_optimize_join_order_limit = 0;
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
-- `_part_offset` is the physical row position; a descending key reverses it relative to `k`, so keep the key ascending.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS lazy_mask_left;
DROP TABLE IF EXISTS lazy_mask_right1;
DROP TABLE IF EXISTS lazy_mask_right2;

CREATE TABLE lazy_mask_left (k UInt64, s String, heavy String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE lazy_mask_right1 (k UInt64, h1 String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE lazy_mask_right2 (k UInt64, h2 String) ENGINE = MergeTree ORDER BY k;

INSERT INTO lazy_mask_left SELECT number, toString(number % 7), concat('l', toString(number)) FROM numbers(100);
INSERT INTO lazy_mask_right1 SELECT number * 2, concat('a', toString(number)) FROM numbers(50);
INSERT INTO lazy_mask_right2 SELECT number * 2, concat('b', toString(number)) FROM numbers(50);

-- One part of 100 rows in key order, so `_part_starting_offset` is 0 and `_part_offset` is the key of the row.
OPTIMIZE TABLE lazy_mask_left FINAL;

SELECT '-- the read of the left side already outputs both part offset columns';
-- With the setting on both sides are read lazily; with it off nothing is.
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') AS lazy_reads,
    countIf(explain LIKE '%Lazily read columns: heavy%') AS lazy_heavy,
    countIf(explain LIKE '%Lazily read columns: h1%') AS lazy_h1
FROM (EXPLAIN PLAN SELECT l.k, l._part_offset, l._part_starting_offset, l.heavy, r.h1
    FROM lazy_mask_left AS l JOIN lazy_mask_right1 AS r ON l.k = r.k
    ORDER BY l.s, l.k LIMIT 4 SETTINGS query_plan_lazy_materialization_for_join = 1);

SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') AS lazy_reads,
    countIf(explain LIKE '%Lazily read columns: heavy%') AS lazy_heavy,
    countIf(explain LIKE '%Lazily read columns: h1%') AS lazy_h1
FROM (EXPLAIN PLAN SELECT l.k, l._part_offset, l._part_starting_offset, l.heavy, r.h1
    FROM lazy_mask_left AS l JOIN lazy_mask_right1 AS r ON l.k = r.k
    ORDER BY l.s, l.k LIMIT 4 SETTINGS query_plan_lazy_materialization_for_join = 0);

SELECT l.k, l._part_offset, l._part_starting_offset, l.heavy, r.h1
FROM lazy_mask_left AS l JOIN lazy_mask_right1 AS r ON l.k = r.k
ORDER BY l.s, l.k LIMIT 4
SETTINGS query_plan_lazy_materialization_for_join = 1;

SELECT l.k, l._part_offset, l._part_starting_offset, l.heavy, r.h1
FROM lazy_mask_left AS l JOIN lazy_mask_right1 AS r ON l.k = r.k
ORDER BY l.s, l.k LIMIT 4
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- the padded side holds two reads, so one of them is masked instead of read lazily';
-- Only `r2.h2` is deferred: the read of `r1` reads no column lazily, but it still carries a row index.
SELECT countIf(explain LIKE '%Lazily read columns: h2%') AS lazy_h2,
    countIf(explain LIKE '%Lazily read columns: h1%') AS lazy_h1,
    countIf(explain LIKE '%__global_row_index_1%') > 0 AS masked_read_has_row_index,
    countIf(explain LIKE '%__global_row_index_2%') > 0 AS lazy_read_has_row_index
FROM (EXPLAIN PLAN SELECT l.k, l.heavy, t.h2 FROM lazy_mask_left AS l
    LEFT JOIN (SELECT r1.k AS k, r2.h2 AS h2 FROM lazy_mask_right1 AS r1 JOIN lazy_mask_right2 AS r2 ON r1.k = r2.k) AS t
    ON l.k = t.k ORDER BY l.s, l.k LIMIT 4
    SETTINGS join_use_nulls = 1, query_plan_lazy_materialization_for_join = 1);

SELECT countIf(explain LIKE '%Lazily read columns: h2%') AS lazy_h2,
    countIf(explain LIKE '%Lazily read columns: h1%') AS lazy_h1,
    countIf(explain LIKE '%__global_row_index_1%') > 0 AS masked_read_has_row_index,
    countIf(explain LIKE '%__global_row_index_2%') > 0 AS lazy_read_has_row_index
FROM (EXPLAIN PLAN SELECT l.k, l.heavy, t.h2 FROM lazy_mask_left AS l
    LEFT JOIN (SELECT r1.k AS k, r2.h2 AS h2 FROM lazy_mask_right1 AS r1 JOIN lazy_mask_right2 AS r2 ON r1.k = r2.k) AS t
    ON l.k = t.k ORDER BY l.s, l.k LIMIT 4
    SETTINGS join_use_nulls = 1, query_plan_lazy_materialization_for_join = 0);

SELECT l.k, l.heavy, t.h2
FROM lazy_mask_left AS l
LEFT JOIN (SELECT r1.k AS k, r2.h2 AS h2 FROM lazy_mask_right1 AS r1 JOIN lazy_mask_right2 AS r2 ON r1.k = r2.k) AS t
ON l.k = t.k
ORDER BY l.s, l.k LIMIT 4
SETTINGS join_use_nulls = 1, query_plan_lazy_materialization_for_join = 1;

SELECT l.k, l.heavy, t.h2
FROM lazy_mask_left AS l
LEFT JOIN (SELECT r1.k AS k, r2.h2 AS h2 FROM lazy_mask_right1 AS r1 JOIN lazy_mask_right2 AS r2 ON r1.k = r2.k) AS t
ON l.k = t.k
ORDER BY l.s, l.k LIMIT 4
SETTINGS join_use_nulls = 1, query_plan_lazy_materialization_for_join = 0;

DROP TABLE lazy_mask_left;
DROP TABLE lazy_mask_right1;
DROP TABLE lazy_mask_right2;
