-- Tags: no-object-storage
-- Tag no-object-storage: tables on remote disks are not read lazily below an aggregation.

-- With `GROUP BY ... LIMIT n`, `argMax` and similar functions find the row of the value, and the value is read only for the n groups, if that saves enough reading.

SET enable_analyzer = 1, enable_parallel_replicas = 0, make_distributed_plan = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET query_plan_lazy_materialization_through_aggregation = 1, query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10000;
SET optimize_aggregation_in_order = 0;

-- 100 granules and 200 MB of `s`.
CREATE TABLE t (id UInt64, g UInt64, k UInt64, nk Nullable(UInt64), s String, ns Nullable(String), n UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1000, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t SELECT number, number % 1000, cityHash64(number) AS k, k, number || repeat('x', 2000) AS s, s, number FROM numbers(100000);

SELECT '-- columns read lazily';
SELECT 'argMax', trim(explain) FROM (EXPLAIN actions = 1 SELECT g, argMax(s, k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3) WHERE explain LIKE '%Lazily read columns%';
SELECT 'argMin of expressions', trim(explain) FROM (EXPLAIN actions = 1 SELECT g, argMin(upper(s), k), argMin((n, s), k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3) WHERE explain LIKE '%Lazily read columns%';
SELECT 'any', trim(explain) FROM (EXPLAIN actions = 1 SELECT g, any(s), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3) WHERE explain LIKE '%Lazily read columns%';
SELECT 'no ORDER BY', trim(explain) FROM (EXPLAIN actions = 1 SELECT id, anyLast(s) FROM t GROUP BY id LIMIT 3) WHERE explain LIKE '%Lazily read columns%';
SELECT 'two comparison keys, the larger column', trim(explain) FROM (EXPLAIN actions = 1 SELECT g, argMax(n, id), argMax(s, k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

SELECT '-- not used';
SELECT 'disabled', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3 SETTINGS query_plan_lazy_materialization_through_aggregation = 0);
SELECT 'Nullable value', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(ns, k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3);
SELECT 'Nullable comparison key', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, nk), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3);
SELECT 'combinator', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMaxIf(s, k, n > 5), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3);
SELECT 'HAVING', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k) AS a, max(k) AS m FROM t GROUP BY g HAVING a != '' ORDER BY m, g LIMIT 3);
SELECT 'sort key', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k) AS a FROM t GROUP BY g ORDER BY a LIMIT 3);
SELECT 'column of another aggregate', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), uniq(s) AS u FROM t GROUP BY g ORDER BY u, g LIMIT 3);
SELECT 'no GROUP BY', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT argMax(s, k), max(k) AS m FROM t ORDER BY m LIMIT 3);
SELECT 'totals', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), max(k) AS m FROM t GROUP BY g WITH TOTALS ORDER BY m, g LIMIT 3);
SELECT 'ties', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), max(k) AS m FROM t GROUP BY g ORDER BY m LIMIT 3 WITH TIES);
SELECT 'part of the value is not computed from columns', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s || materialize('x'), k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3);
SELECT 'narrow column', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(n, k), max(k) AS m FROM t GROUP BY g ORDER BY m, g LIMIT 3);
SELECT 'filter', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), max(k) AS m FROM t WHERE n % 2 = 0 GROUP BY g ORDER BY m, g LIMIT 3 SETTINGS optimize_move_to_prewhere = 0);
SELECT 'large limit with GROUP BY top-K', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT id, argMax(s, k) FROM t GROUP BY id ORDER BY id LIMIT 101 SETTINGS enable_group_by_top_k_optimization = 1, query_plan_max_limit_for_top_k_optimization = 1000);
SELECT 'PREWHERE', countIf(explain LIKE '%Lazily%') FROM (EXPLAIN SELECT g, argMax(s, k), max(k) AS m FROM t PREWHERE n % 2 = 0 GROUP BY g ORDER BY m, g LIMIT 3);

SELECT '-- results';
-- The aggregation selects the best groups by `m`, which is not its fourth aggregate any more when the lazy ones are replaced by one.
SELECT g, substring(argMax(s, k), 1, 8), substring(argMax(upper(s), k), 1, 8) || toString(g), count() AS c, argMax(n, k), max(k) AS m FROM t GROUP BY g ORDER BY m LIMIT 3 SETTINGS group_by_two_level_threshold = 1;
SELECT id, substring(any(s), 1, 8), max(k) AS m FROM t GROUP BY id ORDER BY m LIMIT 3 SETTINGS group_by_two_level_threshold = 1;
-- `s` and `g` have another meaning above the aggregation.
SELECT s, substring(g, 1, 8) FROM (SELECT t.g AS s, argMax(t.s, k) AS g, max(k) AS m FROM t GROUP BY t.g) ORDER BY m LIMIT 3;
SELECT x, substring(argMax(s, k), 1, 8) FROM t ARRAY JOIN [g % 3, 5] AS x GROUP BY x ORDER BY x LIMIT 3;

DROP TABLE t;
