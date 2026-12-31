-- A constant GROUP BY key is removed also without aggregate functions, if another key stays and one server plans the whole aggregation.

-- Parallel replicas and `group_by_use_nulls` keep the key.
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, group_by_use_nulls = 0;

DROP TABLE IF EXISTS t_constant_key;
CREATE TABLE t_constant_key (k UInt64, PROJECTION p (SELECT 'x', k GROUP BY 'x', k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_constant_key SELECT number % 3 FROM numbers(1000);

-- `pretty = 0` shows the keys by name.
SELECT 'the key is removed';
SELECT countIf(explain ILIKE '%Keys:%') > 0, countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k FROM numbers(10) GROUP BY 'x', k);
SELECT countIf(explain ILIKE '%Keys:%') > 0, countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k, number % 2 AS g FROM numbers(10) GROUP BY GROUPING SETS (('x', k), (g)));
-- A distributed plan keeps a constant of 1 MiB or more.
SELECT countIf(explain ILIKE '%Keys:%') > 0, countIf(explain ILIKE '%Keys:%repeat(%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k, number % 2 AS g FROM numbers(10) GROUP BY GROUPING SETS ((repeat('xx', 1000000), k), (g))
    SETTINGS make_distributed_plan = 0);
SELECT countIf(explain ILIKE '%Keys:%') > 0, countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT k, k % 2 AS g FROM t_constant_key GROUP BY GROUPING SETS (('x', k), (g))
    SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0, use_statistics = 0,
        distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3);
SELECT countIf(explain ILIKE '%Keys:%') > 0, countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT k FROM t_constant_key GROUP BY GROUPING SETS (('x', k))
    SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0, use_statistics = 0,
        distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3);

SELECT 'the key stays';
SELECT countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT 1 FROM numbers(10) GROUP BY 'x');
SELECT countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k FROM numbers(10) GROUP BY ROLLUP('x', k));
SELECT countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k FROM numbers(10) GROUP BY GROUPING SETS (('x', k), ('x')));
SELECT countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT number AS k FROM numbers(10) GROUP BY GROUPING SETS (('x', k)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%Keys:%\'x\'%') > 0
FROM (EXPLAIN actions = 1, pretty = 0 SELECT k FROM remote('127.0.0.{1,2}', currentDatabase(), t_constant_key) GROUP BY 'x', k);

SELECT 'results';
SELECT 'x' AS s, number % 3 AS k FROM numbers(10) GROUP BY s, k ORDER BY k;
SELECT 'x' AS s, number % 3 AS k FROM numbers(10) GROUP BY s, k WITH TOTALS ORDER BY k;
SELECT 'x' AS s, number % 2 AS k, grouping(s), grouping(k) FROM numbers(4) GROUP BY GROUPING SETS ((s, k), (k), (s), ()) ORDER BY ALL;
SELECT 'x' AS s, number % 2 AS k, grouping(s), grouping(k) FROM numbers(0) GROUP BY GROUPING SETS ((s, k), (k), (s), ()) ORDER BY ALL;
SELECT length(c), number % 2 AS k FROM numbers(4) GROUP BY GROUPING SETS ((repeat('xx', 1000000) AS c, k), (k), (c), ()) ORDER BY ALL;
SELECT length(c), number % 2 AS k FROM numbers(0) GROUP BY GROUPING SETS ((repeat('xx', 1000000) AS c, k), (k), (c), ()) ORDER BY ALL;
SELECT 1 FROM numbers(3) GROUP BY 1;
SELECT 1 FROM numbers(3) GROUP BY 'x', materialize(1);
SELECT 'x' AS s, number % 3 AS k FROM numbers(10) GROUP BY s, k HAVING s = 'x' AND k > 0 ORDER BY s, k;
SELECT 'x' AS s, number % 3 AS k FROM numbers(10) GROUP BY s, k ORDER BY s, k LIMIT 1 BY s;
SELECT dumpColumnStructure(s) LIKE 'String, Const(%', k FROM (SELECT 'x' AS s, number % 2 AS k FROM numbers(4) GROUP BY s, k) ORDER BY k;
SELECT dumpColumnStructure('x' AS s) LIKE 'String, Const(%', number % 2 AS k FROM numbers(4) GROUP BY s, k ORDER BY k;
SELECT NULL AS n, toLowCardinality('y') AS l, [1, 2] AS a, number % 2 AS k, toTypeName(n), toTypeName(l) FROM numbers(4) GROUP BY n, l, a, k ORDER BY k;

SELECT 'remote';
SELECT 'x' AS s, k FROM remote('127.0.0.{1,2}', currentDatabase(), t_constant_key) GROUP BY s, k ORDER BY k;
SELECT 'x' AS s, k FROM remote('127.0.0.{1,2}', currentDatabase(), t_constant_key) GROUP BY s, k ORDER BY k SETTINGS distributed_group_by_no_merge = 1;

SELECT 'projection';
SELECT 'x' AS s, k FROM t_constant_key GROUP BY s, k ORDER BY k
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

DROP TABLE t_constant_key;
