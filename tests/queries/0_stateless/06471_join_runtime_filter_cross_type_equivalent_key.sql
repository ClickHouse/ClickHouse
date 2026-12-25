-- A JOIN runtime filter on a key of one side of an inner JOIN is also applied to the other side,
-- by the equality of the keys. It must be so when the two keys have different types as well:
-- then it is applied to the other side's key cast to the common type.

SET enable_analyzer = 1;
SET explain_query_plan_default = 'legacy';
SET enable_join_runtime_filters = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_filter_push_down = 1;
SET enable_parallel_replicas = 0;
SET query_plan_join_swap_table = 0; -- Pinned because the test asserts on the plan
SET query_plan_optimize_join_order_limit = 0; -- Pinned for the same reason
SET query_plan_optimize_join_order_randomize = 0; -- Pinned for the same reason
SET join_algorithm = 'hash';
SET join_use_nulls = 0;

DROP TABLE IF EXISTS t_small;
DROP TABLE IF EXISTS t_large;

CREATE TABLE t_small (k Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_large (k Int32, v Int64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_small SELECT number FROM numbers(100);
INSERT INTO t_large SELECT number % 50, number FROM numbers(10000);

-- The filter built from `r` is applied to `agg.k`, moves below the aggregation to `s.k` (Int64),
-- and from there to `l.k` (Int32).
SELECT count() > 0
FROM
(
    EXPLAIN actions = 1
    SELECT count(), sum(agg.v)
    FROM
    (
        SELECT s.k AS k, sum(l.v) AS v
        FROM (SELECT k FROM t_small WHERE k < 60 LIMIT 1 BY k) AS s
        INNER JOIN t_large AS l ON s.k = l.k
        GROUP BY s.k
    ) AS agg
    INNER JOIN (SELECT k FROM t_small WHERE k IN (7, 8) LIMIT 1 BY k) AS r ON agg.k = r.k
)
WHERE explain LIKE '%__applyFilter(%_CAST(__table%.k, \'Int64\'%';

SELECT count(), sum(agg.v)
FROM
(
    SELECT s.k AS k, sum(l.v) AS v
    FROM (SELECT k FROM t_small WHERE k < 60 LIMIT 1 BY k) AS s
    INNER JOIN t_large AS l ON s.k = l.k
    GROUP BY s.k
) AS agg
INNER JOIN (SELECT k FROM t_small WHERE k IN (7, 8) LIMIT 1 BY k) AS r ON agg.k = r.k;

-- A function that tells the cast from the key is still not moved to the other side, unlike a function of the value.
SELECT countIf(explain LIKE '%greater(__filterpushdown_cast%'), countIf(explain LIKE '%toColumnTypeName(__filterpushdown_cast%'), countIf(explain LIKE '%isConstant(__filterpushdown_cast%')
FROM
(
    EXPLAIN actions = 1
    SELECT count()
    FROM t_small AS s INNER JOIN t_large AS l ON s.k = l.k
    WHERE s.k > 40 AND toColumnTypeName(s.k) = 'Int64' AND NOT isConstant(s.k)
    SETTINGS enable_join_runtime_filters = 0
);

DROP TABLE t_small;
DROP TABLE t_large;
