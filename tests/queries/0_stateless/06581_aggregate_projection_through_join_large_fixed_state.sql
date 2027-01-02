-- Under a join, a row of an aggregate projection is weighed by the sizes of its aggregate states. The state of
-- `uniqUpTo(100)` has a fixed size, but it keeps up to 100 values: a projection that reduces the rows 64-fold is not read
-- for it, while the same projection is read for `sum` and `count`, which have small states.
-- https://github.com/ClickHouse/ClickHouse/pull/140110

SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_aggregate_projections_through_join = 1,
    query_plan_use_new_logical_join_step = 1, join_use_nulls = 0, max_rows_to_group_by = 0,
    prefer_optimize_projection = 0, force_optimize_projection = 0;

DROP TABLE IF EXISTS fact_large_state;
DROP TABLE IF EXISTS dim_large_state;

CREATE TABLE fact_large_state
(
    k UInt64,
    v UInt64,
    PROJECTION p_large (SELECT k, uniqUpTo(100)(v) GROUP BY k),
    PROJECTION p_small (SELECT k, sum(v), count() GROUP BY k)
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;

CREATE TABLE dim_large_state (id UInt64, name UInt64) ENGINE = MergeTree ORDER BY id;

INSERT INTO fact_large_state SELECT intDiv(number, 64), number FROM numbers(200000);
INSERT INTO dim_large_state SELECT number * 200, number % 10 FROM numbers(1000);

SELECT '-- small states: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p_small)%') FROM
(
    EXPLAIN SELECT d.name, sum(f.v), count() FROM fact_large_state AS f INNER JOIN dim_large_state AS d ON f.k = d.id GROUP BY d.name
);

SELECT '-- a large state of a fixed size: the table is read, unless the projection is preferred';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p_large)%') FROM
(
    EXPLAIN SELECT d.name, uniqUpTo(100)(f.v) FROM fact_large_state AS f INNER JOIN dim_large_state AS d ON f.k = d.id GROUP BY d.name
);
SELECT countIf(explain LIKE '%ReadFromMergeTree (p_large)%') FROM
(
    EXPLAIN SELECT d.name, uniqUpTo(100)(f.v) FROM fact_large_state AS f INNER JOIN dim_large_state AS d ON f.k = d.id GROUP BY d.name
    SETTINGS prefer_optimize_projection = 1
);

SELECT '-- the same result from the table and from the projection';
SELECT d.name, uniqUpTo(100)(f.v) FROM fact_large_state AS f INNER JOIN dim_large_state AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3;
SELECT d.name, uniqUpTo(100)(f.v) FROM fact_large_state AS f INNER JOIN dim_large_state AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3
SETTINGS force_optimize_projection = 1;

DROP TABLE fact_large_state;
DROP TABLE dim_large_state;
