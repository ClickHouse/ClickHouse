-- Under a join, the rows of the parts that do not have the projection are read from the table and aggregated by the
-- group keys of the projection under the join. These keys can be as many as the rows, so such a row costs as much as a
-- row of the table and a row of the projection together: the projection is not read if many rows of the table are in
-- such parts.
-- https://github.com/ClickHouse/ClickHouse/pull/140110

SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_aggregate_projections_through_join = 1,
    query_plan_use_new_logical_join_step = 1, force_optimize_projection = 0, prefer_optimize_projection = 0;
-- The aggregation of the parts without the projection is under the join, where a limit of the number of keys would apply
-- to other keys, so the projection is not used with such a limit (the test configuration sets one).
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS fact_mostly_without_projection;
DROP TABLE IF EXISTS fact_mostly_with_projection;
DROP TABLE IF EXISTS dim;

CREATE TABLE fact_mostly_without_projection (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE fact_mostly_with_projection (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE dim (id UInt64, name UInt64) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES fact_mostly_without_projection;
SYSTEM STOP MERGES fact_mostly_with_projection;

-- A key per row in the old part, which does not have the projection.
INSERT INTO fact_mostly_without_projection SELECT number, number % 4 FROM numbers(180000);
ALTER TABLE fact_mostly_without_projection ADD PROJECTION p (SELECT k, sum(v), count(), avg(v) GROUP BY k);
INSERT INTO fact_mostly_without_projection SELECT 180000 + intDiv(number, 64), number % 4 FROM numbers(20000);

INSERT INTO fact_mostly_with_projection SELECT number, number % 4 FROM numbers(2000);
ALTER TABLE fact_mostly_with_projection ADD PROJECTION p (SELECT k, sum(v), count(), avg(v) GROUP BY k);
INSERT INTO fact_mostly_with_projection SELECT 2000 + intDiv(number, 64), number % 4 FROM numbers(198000);

INSERT INTO dim SELECT number * 100, number % 10 FROM numbers(2000);

SELECT '-- most rows are in the part without the projection: the table is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_mostly_without_projection AS f LEFT JOIN dim AS d ON f.k = d.id GROUP BY d.name);

SELECT '-- the same with prefer_optimize_projection: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_mostly_without_projection AS f LEFT JOIN dim AS d ON f.k = d.id GROUP BY d.name
SETTINGS prefer_optimize_projection = 1);

SELECT '-- most rows are in the part with the projection: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') AS projection
FROM (EXPLAIN SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_mostly_with_projection AS f LEFT JOIN dim AS d ON f.k = d.id GROUP BY d.name);

SELECT '-- the same results from the table and from the projection';
SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_mostly_without_projection AS f LEFT JOIN dim AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3;
SELECT d.name, sum(f.v), count(), avg(f.v) FROM fact_mostly_without_projection AS f LEFT JOIN dim AS d ON f.k = d.id GROUP BY d.name ORDER BY d.name LIMIT 3
SETTINGS force_optimize_projection = 1;

DROP TABLE fact_mostly_without_projection;
DROP TABLE fact_mostly_with_projection;
DROP TABLE dim;
