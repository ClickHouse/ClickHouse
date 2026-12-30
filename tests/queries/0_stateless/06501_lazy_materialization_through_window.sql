-- Tags: no-object-storage
-- Tag no-object-storage: tables on remote disks are not read lazily below a window.

-- With a window function below `LIMIT n`, the columns that only the result needs are read only for the n rows, if that saves enough reading.

SET enable_analyzer = 1, enable_parallel_replicas = 0, make_distributed_plan = 0;
SET query_plan_lazy_materialization_through_window = 1, query_plan_optimize_lazy_materialization = 1, query_plan_lazy_materialization_for_join = 1;
SET query_plan_max_limit_for_lazy_materialization = 10000, optimize_read_in_order = 1, optimize_read_in_window_order = 1;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0;

-- 100 granules and 200 MB of `s`.
CREATE TABLE t (id UInt64, g UInt64, k UInt64, s String, n UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1000, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t SELECT number, number % 1000, cityHash64(number) % 1000003, number || repeat('x', 2000), number FROM numbers(100000);

CREATE VIEW w AS SELECT *, row_number() OVER (PARTITION BY g ORDER BY k, id) AS rn FROM t;

SELECT '-- lazy reads in the plan';
SELECT 'window', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w ORDER BY k, id LIMIT 3);
SELECT 'filter by the result', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w WHERE rn = 1 ORDER BY k, id LIMIT 3);
SELECT 'two windows', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT *, sum(rn) OVER (PARTITION BY k % 10 ORDER BY id) AS c FROM w ORDER BY k, id LIMIT 3);
SELECT 'below a join', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT w.*, r.x FROM w LEFT JOIN (SELECT number AS id, number + 1 AS x FROM numbers(10)) AS r ON r.id = w.id ORDER BY w.k, w.id LIMIT 3);
SELECT 'large limit, but no sort of `s`', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w ORDER BY k, id LIMIT 80);
SELECT 'only the window sorts all rows', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w ORDER BY id LIMIT 3);

SELECT 'no ORDER BY', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w LIMIT 3);
-- The window reads no column of the table, and the one that has to stay is not `s`.
SELECT 'empty window', countIf(explain LIKE '%Lazily read columns: s%') FROM (EXPLAIN SELECT s, n, count() OVER () AS c FROM t ORDER BY c LIMIT 3);

SELECT '-- not used';
SELECT 'disabled', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w ORDER BY k, id LIMIT 3 SETTINGS query_plan_lazy_materialization_through_window = 0);
SELECT 'argument of the window', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT *, any(s) OVER (PARTITION BY g) AS a FROM t ORDER BY k, id LIMIT 3);
SELECT 'narrow columns', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT n, rn FROM w ORDER BY k, id LIMIT 3);
SELECT 'large limit', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT *, count() OVER () AS c FROM t ORDER BY k, id LIMIT 80);
SELECT 'filter of the table', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT *, count() OVER (PARTITION BY g) AS c FROM t WHERE k % 2 = 0 ORDER BY k, id LIMIT 3);
SELECT 'read in order', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT *, row_number() OVER (ORDER BY id) AS c FROM t ORDER BY id LIMIT 3);
SELECT 'ties', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM w ORDER BY k LIMIT 3 WITH TIES);

SELECT '-- results';
SELECT id, g, k, length(s), substring(s, 1, 8), rn FROM w WHERE rn = 2 ORDER BY k, id LIMIT 3;
SELECT id, substring(s, 1, 8), rn, c FROM (SELECT *, sum(rn) OVER (PARTITION BY k % 10 ORDER BY id) AS c FROM w) ORDER BY k, id LIMIT 3;
SELECT w.id, substring(w.s, 1, 8), w.rn, r.x FROM w LEFT JOIN (SELECT number AS id, number + 1 AS x FROM numbers(10)) AS r ON r.id = w.id ORDER BY r.x DESC, w.k, w.id LIMIT 3;
SELECT q.id, substring(q.s, 1, 8), q.rn, r.x FROM (SELECT number * 50000 AS id, number AS x FROM numbers(4)) AS r LEFT JOIN w AS q ON r.id = q.id ORDER BY r.x DESC LIMIT 3 SETTINGS join_use_nulls = 1;

-- An expression below the window reads `g`, which the step above the window drops, and `s` has another meaning above it.
SELECT substring(c, 1, 12), s FROM (SELECT concat(toString(g), '-', s) AS c, k AS s, id, row_number() OVER (PARTITION BY g ORDER BY k, id) AS rn FROM t) WHERE rn = 1 ORDER BY s, id LIMIT 3;

DROP VIEW w;
DROP TABLE t;
