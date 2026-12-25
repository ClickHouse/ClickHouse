-- Under a join, an aggregate projection is read only if it reduces the rows of the table enough to pay for reading its
-- aggregate states one by one and passing them through the join: fewer marks alone are not enough.
-- https://github.com/ClickHouse/ClickHouse/pull/140110

SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_aggregate_projections_through_join = 1,
    query_plan_use_new_logical_join_step = 1, force_optimize_projection = 0, prefer_optimize_projection = 0;

DROP TABLE IF EXISTS fact_two_rows_per_key;
DROP TABLE IF EXISTS fact_many_rows_per_key;
DROP TABLE IF EXISTS dim;

CREATE TABLE fact_two_rows_per_key (k UInt64, v UInt8, PROJECTION p (SELECT k, sum(v), count(), avg(v) GROUP BY k))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE fact_many_rows_per_key (k UInt64, v UInt8, PROJECTION p (SELECT k, sum(v), count(), avg(v) GROUP BY k))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE dim (id UInt64, name UInt64) ENGINE = MergeTree ORDER BY id;

INSERT INTO fact_two_rows_per_key SELECT intDiv(number, 2), number % 4 FROM numbers(200000);
INSERT INTO fact_many_rows_per_key SELECT intDiv(number, 64), number % 4 FROM numbers(200000);
INSERT INTO dim SELECT number * 20, number % 10 FROM numbers(10000);

SELECT '-- two rows per key: the projection reads fewer marks, but the table is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_two_rows_per_key AS f INNER JOIN dim AS d ON f.k = d.id GROUP BY d.name);

SELECT '-- the same with prefer_optimize_projection: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_two_rows_per_key AS f INNER JOIN dim AS d ON f.k = d.id GROUP BY d.name
SETTINGS prefer_optimize_projection = 1);

SELECT '-- 64 rows per key: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_many_rows_per_key AS f INNER JOIN dim AS d ON f.k = d.id GROUP BY d.name);

SELECT '-- the same results from the table and from the projection';
SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_two_rows_per_key AS f INNER JOIN dim AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3;
SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_two_rows_per_key AS f INNER JOIN dim AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3
SETTINGS force_optimize_projection = 1;

DROP TABLE fact_two_rows_per_key;
DROP TABLE fact_many_rows_per_key;
DROP TABLE dim;
