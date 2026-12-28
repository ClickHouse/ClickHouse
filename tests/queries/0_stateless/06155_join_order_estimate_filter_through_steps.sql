-- Random settings limits: use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_limit=(10, None); query_plan_optimize_join_order_randomize=(0, 0)
-- The row estimate of a join input accounts for a filter stacked on another filter and for a filter above an
-- expression, as when the steps are merged. https://github.com/ClickHouse/ClickHouse/issues/140497

SET enable_parallel_replicas = 0, join_algorithm = 'hash', query_plan_join_swap_table = 'auto';

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
CREATE TABLE t1 (k UInt64, b UInt64 STATISTICS(basic, uniq)) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '', index_granularity = 100;
INSERT INTO t1 SELECT number, if(number = 0, 1, number + 2) FROM numbers(100000);
CREATE TABLE t2 (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '', index_granularity = 100;
INSERT INTO t2 SELECT number FROM numbers(100);

SELECT '-- a filter stacked on another filter is estimated as the merged filter';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b FROM t1 WHERE k != 5) WHERE b = 1) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_filters = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b FROM t1 WHERE k != 5) WHERE b = 1) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_filters = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS stacked
SELECT toUInt64OrZero(merged) BETWEEN 1 AND 10 AND merged = stacked;

SELECT '-- filters with a stateful function are not merged, and the stacked ones keep at most the rows of the outer one';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM t1 WHERE b = 1 AND rowNumberInAllBlocks() >= 0) AS s INNER JOIN t2 ON s.k = t2.k)
        WHERE explain LIKE '%⋈%' LIMIT 1) AS outer_alone,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b FROM t1 WHERE rowNumberInAllBlocks() >= 0) WHERE b = 1 AND rowNumberInAllBlocks() >= 0) AS s
        INNER JOIN t2 ON s.k = t2.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS stacked
SELECT toUInt64OrZero(outer_alone) BETWEEN 1 AND 10 AND stacked != '' AND toUInt64OrZero(stacked) <= toUInt64OrZero(outer_alone);

SELECT '-- filters with a stateful function are not merged, and the stacked ones keep at most the rows of the inner one';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM t1 WHERE b = 1) AS s INNER JOIN t2 ON s.k = t2.k)
        WHERE explain LIKE '%⋈%' LIMIT 1) AS inner_alone,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b FROM t1 WHERE b = 1) WHERE rowNumberInAllBlocks() >= 0) AS s
        INNER JOIN t2 ON s.k = t2.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS stacked
SELECT toUInt64OrZero(inner_alone) BETWEEN 1 AND 10 AND stacked != '' AND toUInt64OrZero(stacked) <= toUInt64OrZero(inner_alone);

SELECT '-- a filter above an expression is estimated as the filter the expression is merged into';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b AS a FROM t1) WHERE a = 1) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b AS a FROM t1) WHERE a = 1) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) BETWEEN 1 AND 10 AND merged = over_expression;

SELECT '-- a filter above an expression that computes the filtered column is estimated as the filter the expression is merged into';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, toFloat64(b) AS a FROM t1) WHERE a > 0) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, toFloat64(b) AS a FROM t1) WHERE a > 0) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) > 90000 AND merged = over_expression;

SELECT '-- a filter above an expression that compares two names of one column passes every row, as when merged';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b AS a, b FROM t1) WHERE a = b) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b AS a, b FROM t1) WHERE a = b) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) > 90000 AND merged = over_expression;

SELECT '-- a filter that compares equal expressions computed by different steps passes every row, as when merged';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, y1, x2 * 2 AS y2 FROM (SELECT k, y1, b + 1 AS x2 FROM (SELECT k, b, x1 * 2 AS y1 FROM (SELECT k, b, b + 1 AS x1 FROM t1)))) WHERE y1 = y2) AS s
        INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, y1, x2 * 2 AS y2 FROM (SELECT k, y1, b + 1 AS x2 FROM (SELECT k, b, x1 * 2 AS y1 FROM (SELECT k, b, b + 1 AS x1 FROM t1)))) WHERE y1 = y2) AS s
        INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) > 90000 AND merged = over_expression;

SELECT '-- expressions that depend on the names of their arguments are not equal, as when merged';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, formatRow('JSONEachRow', a) AS x, formatRow('JSONEachRow', c) AS y FROM (SELECT k, b AS a, b AS c FROM t1)) WHERE x = y) AS s
        INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, formatRow('JSONEachRow', a) AS x, formatRow('JSONEachRow', c) AS y FROM (SELECT k, b AS a, b AS c FROM t1)) WHERE x = y) AS s
        INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) BETWEEN 20000 AND 40000 AND merged = over_expression;

SELECT '-- a filter that reads a constant flag computed below passes every row, as when merged';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, materialize(1) AS keep FROM t1 WHERE b != 5) WHERE keep) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, materialize(1) AS keep FROM t1 WHERE b != 5) WHERE keep) AS s INNER JOIN t2 ON s.k = t2.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT toUInt64OrZero(merged) > 90000 AND merged = over_expression;

SELECT '-- the same without statistics: the row count stays known';
WITH
    (SELECT extract(explain, 's\\[([^\\]]+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, materialize(1) AS keep FROM t2) WHERE keep) AS s INNER JOIN t1 ON s.k = t1.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 1) WHERE explain LIKE '%⋈%' LIMIT 1) AS merged,
    (SELECT extract(explain, 's\\[([^\\]]+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, materialize(1) AS keep FROM t2) WHERE keep) AS s INNER JOIN t1 ON s.k = t1.k
        SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0) WHERE explain LIKE '%⋈%' LIMIT 1) AS over_expression
SELECT merged = 'no_stats~100' AND merged = over_expression;

SELECT '-- the filtered input builds the hash table: stacked filters, and a filter above an expression';
SELECT countIf(explain LIKE '%⋈ s[%') FROM (EXPLAIN PLAN
    SELECT count() FROM (SELECT k FROM (SELECT k, b FROM t1 WHERE rowNumberInAllBlocks() >= 0) WHERE b = 1 AND rowNumberInAllBlocks() >= 0) AS s
    INNER JOIN t2 ON s.k = t2.k);
SELECT countIf(explain LIKE '%⋈ s[%') FROM (EXPLAIN PLAN
    SELECT count() FROM (SELECT k FROM (SELECT k, b AS a FROM t1) WHERE a = 1) AS s INNER JOIN t2 ON s.k = t2.k
    SETTINGS query_plan_filter_push_down = 0, query_plan_merge_expressions = 0);

SELECT '-- a filter above a window keeps its conditions on the columns below, also over another filter';
WITH
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b, row_number() OVER (PARTITION BY k % 100 ORDER BY k) AS rn FROM t1) WHERE rn = 1 AND b = 1) AS s
        INNER JOIN t2 ON s.k = t2.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS outer_alone,
    (SELECT extract(explain, 's\\[(\\d+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, b, row_number() OVER (PARTITION BY k % 100 ORDER BY k) AS rn FROM t1 WHERE k != 5) WHERE rn = 1 AND b = 1) AS s
        INNER JOIN t2 ON s.k = t2.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS stacked
SELECT toUInt64OrZero(outer_alone) BETWEEN 1 AND 10 AND stacked != '' AND toUInt64OrZero(stacked) <= toUInt64OrZero(outer_alone);
SELECT countIf(explain LIKE '%⋈ s[%') FROM (EXPLAIN PLAN
    SELECT count() FROM (SELECT k FROM (SELECT k, b, row_number() OVER (PARTITION BY k % 100 ORDER BY k) AS rn FROM t1 WHERE k != 5) WHERE rn = 1 AND b = 1) AS s
    INNER JOIN t2 ON s.k = t2.k);

SELECT '-- a filter above a window over a filter that prunes nothing at plan time leaves the rows unknown';
WITH
    (SELECT extract(explain, 's\\[([^\\]]+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, row_number() OVER (PARTITION BY k % 10 ORDER BY k) AS rn FROM t2) WHERE rn = 1) AS s
        INNER JOIN t1 ON s.k = t1.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS outer_alone,
    (SELECT extract(explain, 's\\[([^\\]]+)\\]') FROM (EXPLAIN PLAN
        SELECT count() FROM (SELECT k FROM (SELECT k, row_number() OVER (PARTITION BY k % 10 ORDER BY k) AS rn FROM t2 WHERE k = k) WHERE rn = 1) AS s
        INNER JOIN t1 ON s.k = t1.k) WHERE explain LIKE '%⋈%' LIMIT 1) AS stacked
SELECT outer_alone = 'no_stats~?' AND outer_alone = stacked;

DROP TABLE t1;
DROP TABLE t2;
