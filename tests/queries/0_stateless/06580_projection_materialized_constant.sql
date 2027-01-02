-- https://github.com/ClickHouse/ClickHouse/issues/148363
-- A query that a projection answers must not see `materialize(<constant>)` as a constant: a function above it
-- would be computed for a branch that no row takes, or would return another value.

SET enable_parallel_replicas = 0;
-- The queries fail if a projection is not used.
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection = 1;

CREATE TABLE t_aggregate (v UInt32, PROJECTION p (SELECT v, count() GROUP BY v)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_aggregate SELECT number % 10 FROM numbers(1000);

CREATE TABLE t_partition (p UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition SELECT number % 5 FROM numbers(100);

CREATE TABLE t_normal (v UInt32, id UInt32, f FixedString(4), PROJECTION p (SELECT v, id, f ORDER BY v)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 100;
INSERT INTO t_normal SELECT number % 1000, number, 'abcd' FROM numbers(10000);

CREATE TABLE t_where (v UInt32, s String, PROJECTION p (SELECT s, count() WHERE v = 3 GROUP BY s)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_where SELECT number % 10, toString(number % 2) FROM numbers(1000);

SELECT 'aggregate projection, exception';
SELECT count(), sum(c) FROM (SELECT if(v < 100, v, intDiv(v, materialize(0))) AS k, count() AS c FROM t_aggregate GROUP BY k);

SELECT 'aggregate projection, value';
SELECT max(k) FROM (SELECT if(v < 100, v, 0) + 100 * isConstant(materialize(1)) AS k, count() FROM t_aggregate GROUP BY k);

SELECT 'aggregate projection, constant of a function that reads a column';
SELECT max(k) FROM (SELECT v + 100 * isConstant(materialize(ignore(v))) AS k, count() FROM t_aggregate GROUP BY k);

SELECT 'aggregate projection, IN with an empty subquery';
SELECT max(k) FROM (SELECT v + 100 * isConstant(materialize(v IN (SELECT number FROM numbers(0)))) AS k, count() FROM t_aggregate GROUP BY k);

-- The filter makes the index analysis of the projection build the set while the plan is made.
SELECT 'normal projection, IN with an empty subquery';
SELECT count(), sum(x)
FROM
(
    SELECT if(v < 1000, v, intDiv(v, materialize(v IN (SELECT number FROM numbers(0))))) AS x
    FROM t_normal
    WHERE v < 10 OR v IN (SELECT number FROM numbers(0))
);

SELECT '_minmax_count_projection';
SELECT count(), sum(c) FROM (SELECT if(p < 100, p, toUInt32(materialize('abc'))) AS k, count() AS c FROM t_partition GROUP BY k);
SELECT count() > 0
FROM (EXPLAIN SELECT if(p < 100, p, toUInt32(materialize('abc'))) AS k, count() AS c FROM t_partition GROUP BY k)
WHERE explain ILIKE '%_minmax_count_projection%';

SELECT 'DISTINCT';
SELECT count() FROM (SELECT DISTINCT if(v < 100, v, intDiv(v, materialize(0))) FROM t_aggregate);

SELECT 'normal projection, constants of UNION ALL';
SELECT count(), sum(x)
FROM
(
    SELECT if(d = 0, 0, intDiv(v, d)) AS x
    FROM (SELECT v, 2 AS d FROM t_normal WHERE v < 10 UNION ALL SELECT v, 0 AS d FROM t_normal WHERE v < 10)
);
-- Both branches read the projection.
SELECT count()
FROM
(
    EXPLAIN SELECT if(d = 0, 0, intDiv(v, d)) AS x
    FROM (SELECT v, 2 AS d FROM t_normal WHERE v < 10 UNION ALL SELECT v, 0 AS d FROM t_normal WHERE v < 10)
)
WHERE explain ILIKE '%ReadFromMergeTree (p)%';

SELECT 'normal projection, length of FixedString in UNION ALL';
SELECT count(), sum(x)
FROM
(
    SELECT if(d = 4, 0, intDiv(100, d - 4)) AS x
    FROM (SELECT v, length(f) AS d FROM t_normal WHERE v < 10 UNION ALL SELECT v, 5 AS d FROM t_normal WHERE v < 10)
);
SELECT count()
FROM
(
    EXPLAIN SELECT if(d = 4, 0, intDiv(100, d - 4)) AS x
    FROM (SELECT v, length(f) AS d FROM t_normal WHERE v < 10 UNION ALL SELECT v, 5 AS d FROM t_normal WHERE v < 10)
)
WHERE explain ILIKE '%ReadFromMergeTree (p)%';

SELECT 'projection with WHERE';
SELECT s, count()
FROM (SELECT s, v, materialize(3) AS three FROM t_where)
WHERE v = three
GROUP BY s
ORDER BY s;

DROP TABLE t_aggregate;
DROP TABLE t_partition;
DROP TABLE t_normal;
DROP TABLE t_where;
