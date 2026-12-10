-- Lazy materialization with `LIMIT ... WITH TIES` on one table. The ties are compared by the sort keys, which stay below
-- the `LIMIT`, and the lazy read reads every row that the `LIMIT` lets through. It is used only after a full sort, which
-- keeps all its input rows anyway. Each query is compared with lazy materialization off, and the plan shows whether the
-- columns are read lazily.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS l;

CREATE TABLE l (k UInt64, s String, a UInt64, heavy String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO l SELECT number, toString(number % 7), number % 10, repeat(toString(number), 10) FROM numbers(2000);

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

DROP TABLE l;
