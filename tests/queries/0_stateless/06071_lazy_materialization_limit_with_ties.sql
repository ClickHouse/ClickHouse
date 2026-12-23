-- Lazy materialization with `LIMIT ... WITH TIES`, on one table and over joins. The ties are compared by the sort keys,
-- which stay below the `LIMIT`, and the lazy read reads every row that the `LIMIT` lets through. It is used only after a
-- full sort, which keeps all its input rows anyway, and not after a sort that streams the rows of a read in order or of
-- a merge join. Each query is compared with lazy materialization off, and the plan shows whether columns are read lazily.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_lazy_materialization_for_join = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
-- Pinned so that both sides of a join are read directly, and the join keeps the order it is written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k UInt64, s String, a UInt64, heavy String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
CREATE TABLE r (k UInt64, rs String, rheavy String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO l SELECT number, toString(number % 7), number % 10, repeat(toString(number), 10) FROM numbers(2000);
INSERT INTO r SELECT number % 1000, toString(number % 5), repeat(toString(number), 5) FROM numbers(3000);

SELECT '-- one table';
SELECT count(), sum(a), sum(cityHash64(heavy)) FROM (SELECT a, s, heavy FROM l ORDER BY s LIMIT 3 WITH TIES);
SELECT count(), sum(a), sum(cityHash64(heavy)) FROM (SELECT a, s, heavy FROM l ORDER BY s LIMIT 3 WITH TIES)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT a, s, heavy FROM l ORDER BY s LIMIT 3 WITH TIES);

SELECT '-- one table, two sort keys and an offset that skips a whole group of ties';
SELECT count(), sum(k), sum(cityHash64(heavy)) FROM (SELECT k, s, a, heavy FROM l ORDER BY s, a DESC LIMIT 28, 3 WITH TIES);
SELECT count(), sum(k), sum(cityHash64(heavy)) FROM (SELECT k, s, a, heavy FROM l ORDER BY s, a DESC LIMIT 28, 3 WITH TIES)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT k, s, a, heavy FROM l ORDER BY s, a DESC LIMIT 28, 3 WITH TIES);

SELECT '-- a join, sorted by columns that are not in a sorting key';
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY r.rs, l.s LIMIT 4 WITH TIES);
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY r.rs, l.s LIMIT 4 WITH TIES)
SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY r.rs, l.s LIMIT 4 WITH TIES);

SELECT '-- a LEFT JOIN, the padded side read lazily';
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.a, r.rs LIMIT 3 WITH TIES);
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.a, r.rs LIMIT 3 WITH TIES)
SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.a, r.rs LIMIT 3 WITH TIES);

SELECT '-- a join, a column fixed by the filter, then a column that is not in a sorting key';
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k WHERE l.s = '3' ORDER BY l.s, l.a LIMIT 4 WITH TIES);
SELECT count(), sum(a), sum(cityHash64(heavy)), sum(cityHash64(rheavy)) FROM (
    SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k WHERE l.s = '3' ORDER BY l.s, l.a LIMIT 4 WITH TIES)
SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k WHERE l.s = '3' ORDER BY l.s, l.a LIMIT 4 WITH TIES);

-- Each of these could stream the rows in the order of the sort, so nothing is read lazily: a sort by the sorting key of
-- a table, also after a column that the filter fixes, and a sort after a merge join.
SELECT '-- a join, sorted by a sorting key';
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY l.k LIMIT 4 WITH TIES);
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k WHERE l.s = '3' ORDER BY l.s, l.k LIMIT 4 WITH TIES);
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY r.rs, l.s LIMIT 4 WITH TIES)
SETTINGS join_algorithm = 'full_sorting_merge';

SELECT '-- query_plan_lazy_materialization_with_ties = 0: no lazy read';
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (EXPLAIN actions = 1 SELECT a, s, heavy FROM l ORDER BY s LIMIT 3 WITH TIES)
SETTINGS query_plan_lazy_materialization_with_ties = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT l.a AS a, l.heavy AS heavy, r.rheavy AS rheavy FROM l JOIN r ON l.k = r.k ORDER BY r.rs, l.s LIMIT 4 WITH TIES)
SETTINGS query_plan_lazy_materialization_with_ties = 0;

SELECT '-- a read in order with a filter: no lazy read';
-- The read in order sends the rows as it reads them, and the lazy read would keep the whole group of ties, 66666 rows of
-- 1000 bytes each, in memory. The memory use is not checked: random settings change it too much.
DROP TABLE IF EXISTS t_in_order;
CREATE TABLE t_in_order (id UInt64, k UInt8, heavy String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_in_order SELECT number, number % 2, repeat(toString(number % 10), 1000) FROM numbers(200000);
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (
    EXPLAIN actions = 1 SELECT heavy FROM t_in_order WHERE id % 3 != 0 ORDER BY k LIMIT 1 WITH TIES)
SETTINGS optimize_read_in_order = 1, read_in_order_use_buffering = 0;
SELECT count(), sum(cityHash64(heavy)) FROM (SELECT heavy FROM t_in_order WHERE id % 3 != 0 ORDER BY k LIMIT 1 WITH TIES)
SETTINGS optimize_read_in_order = 1, read_in_order_use_buffering = 0;
DROP TABLE t_in_order;

SELECT '-- a join, sorted by a normal projection chosen after lazy materialization';
DROP TABLE IF EXISTS t_projection;
CREATE TABLE t_projection (id UInt64, k UInt64, day Date, heavy String, PROJECTION by_k (SELECT * ORDER BY k, day))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64;
INSERT INTO t_projection SELECT number, number % 10, toDate('2026-01-01') + number % 3, repeat(toString(number), 10) FROM numbers(3000);

SELECT countIf(explain LIKE '%ReadFromMergeTree (by_k)%'), countIf(explain LIKE '%Read type: InReverseOrder%'),
       countIf(explain LIKE '%Lazily read columns:%')
FROM (EXPLAIN actions = 1 SELECT p.heavy, r.rheavy FROM t_projection AS p LEFT JOIN r ON p.k = r.k
      WHERE p.k = 1 ORDER BY p.day DESC LIMIT 1 WITH TIES)
SETTINGS optimize_use_projections = 1, optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1;

-- Without the projection, the same sort is a full sort and can still read lazily.
SELECT countIf(explain LIKE '%Lazily read columns:%')
FROM (EXPLAIN actions = 1 SELECT p.heavy, r.rheavy FROM t_projection AS p LEFT JOIN r ON p.k = r.k
      WHERE p.k = 1 ORDER BY p.day DESC LIMIT 1 WITH TIES)
SETTINGS optimize_use_projections = 0, optimize_read_in_order = 1, query_plan_read_in_order_through_join = 1;
DROP TABLE t_projection;

DROP TABLE l;
DROP TABLE r;
