-- An aggregate projection of a table that is under a JOIN below the GROUP BY:
-- the states of the projection go through the join and are merged above it.
-- https://github.com/ClickHouse/ClickHouse/issues/140091
-- `force_optimize_projection` makes a query fail with PROJECTION_NOT_USED if it does not read a projection.

SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_aggregate_projections_through_join = 1,
    query_plan_use_new_logical_join_step = 1, join_use_nulls = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS fact_mixed;
DROP TABLE IF EXISTS dim;

CREATE TABLE fact
(
    ts DateTime('UTC'),
    dim_id UInt32,
    user_id UInt64,
    value UInt64,
    PROJECTION by_dim (SELECT dim_id, toDate(ts), sum(value), count(), max(value) GROUP BY dim_id, toDate(ts))
)
ENGINE = MergeTree ORDER BY (ts, user_id);

-- The keys 8 and 9 of `fact` have no row in `dim`, the key 1 has two rows, and the key 100 of `dim` has no row in `fact`.
CREATE TABLE dim (id UInt32, name String, weight UInt8) ENGINE = MergeTree ORDER BY id;

INSERT INTO fact SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number * 600, number % 10, number, number FROM numbers(10000);
INSERT INTO dim SELECT number, 'name' || toString(number % 3), number FROM numbers(8) UNION ALL SELECT 1, 'second', 1 UNION ALL SELECT 100, 'absent', 100;

SELECT '-- INNER JOIN, keys of the other table';
SELECT d.name, sum(f.value), count(), max(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;

SELECT '-- the plan reads the projection, and with the setting disabled it reads the table';
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_dim)%') AS projection, countIf(explain LIKE '%ReadFromMergeTree (%.fact)%') AS fact, countIf(explain LIKE '%ReadFromMergeTree (%.dim)%') AS dim
FROM (EXPLAIN SELECT d.name, sum(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name);
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_dim)%') AS projection, countIf(explain LIKE '%ReadFromMergeTree (%.fact)%') AS fact, countIf(explain LIKE '%ReadFromMergeTree (%.dim)%') AS dim
FROM (EXPLAIN SELECT d.name, sum(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name
SETTINGS optimize_use_aggregate_projections_through_join = 0);
SELECT d.name, sum(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1, optimize_use_aggregate_projections_through_join = 0; -- { serverError PROJECTION_NOT_USED }

SELECT '-- an expression of the table as a key, a filter of the other table';
SELECT toDate(f.ts) AS day, d.name, sum(f.value), count() FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id
WHERE d.weight < 3 GROUP BY day, d.name ORDER BY day, d.name LIMIT 5
SETTINGS force_optimize_projection = 1;

SELECT '-- an expression of a subquery above its filter is computed after the filter on the projection as well: before it, it would divide by zero';
SELECT f.k, sum(f.value), count() FROM (SELECT intDiv(100, toDate(ts) - toDate('2026-01-01')) AS k, dim_id, value FROM fact WHERE toDate(ts) > '2026-01-01') AS f
INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY f.k ORDER BY f.k LIMIT 3
SETTINGS force_optimize_projection = 1, enable_join_runtime_filters = 0, optimize_move_to_prewhere = 0;

SELECT '-- filters of the table applied one after another: the second one would divide by zero for the rows that the first one removes';
SELECT sum(f.value), count() FROM (SELECT dim_id, value FROM fact PREWHERE dim_id != 0 WHERE intDiv(100, dim_id) > 20) AS f
INNER JOIN dim AS d ON f.dim_id = d.id
SETTINGS short_circuit_function_evaluation = 'disable', query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;

SELECT '-- filters of the table, of the other table, and of both';
SELECT d.name, sum(f.value), count() FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id
WHERE f.dim_id > 2 AND toDate(f.ts) >= '2026-02-01' AND f.dim_id + d.weight < 12 AND d.name != 'name2' GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;

SELECT '-- no keys and no rows after the join';
SELECT sum(f.value), count(), max(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id WHERE d.name = 'absent'
SETTINGS force_optimize_projection = 1;

SELECT '-- LEFT JOIN with the table on the left side, RIGHT JOIN with the table on the right side';
SELECT d.name, sum(f.value), count(), max(f.value) FROM fact AS f LEFT JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;
SELECT d.name, sum(f.value), count() FROM dim AS d RIGHT JOIN fact AS f ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;

SELECT '-- SEMI and ANY LEFT JOIN';
SELECT f.dim_id, sum(f.value), count() FROM fact AS f SEMI LEFT JOIN dim AS d ON f.dim_id = d.id GROUP BY f.dim_id ORDER BY f.dim_id
SETTINGS force_optimize_projection = 1;
SELECT sum(f.value), count() FROM fact AS f ANY LEFT JOIN dim AS d ON f.dim_id = d.id
SETTINGS force_optimize_projection = 1;

SELECT '-- ANTI JOIN; an expression that the projection does not store stays above the join: under it, it would divide by zero for the rows that the join removes';
SELECT intDiv(100, f.dim_id) AS k, sum(f.value), count() FROM fact AS f ANTI LEFT JOIN dim AS d ON f.dim_id = d.id GROUP BY k ORDER BY k
SETTINGS force_optimize_projection = 1;

SELECT '-- two joins, a subquery on the other side, USING';
SELECT e.name, sum(f.value), count() FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id INNER JOIN dim AS e ON d.weight = e.id
GROUP BY e.name ORDER BY e.name
SETTINGS force_optimize_projection = 1;
SELECT d.name, sum(f.value), count() FROM fact AS f INNER JOIN (SELECT id, upper(name) AS name FROM dim WHERE weight % 2 = 1) AS d ON f.dim_id = d.id
GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;
SELECT id, sum(value), count() FROM (SELECT dim_id AS id, value, ts FROM fact) AS f INNER JOIN dim AS d USING (id) GROUP BY id ORDER BY id
SETTINGS force_optimize_projection = 1;

SELECT '-- the projection is not used: the join extends the rows of the table with defaults (LEFT with the table on the right, FULL)';
SELECT d.name, sum(f.value), count() FROM dim AS d LEFT JOIN fact AS f ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT d.name, sum(f.value), count() FROM fact AS f FULL JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT '-- the projection is not used: ANY INNER JOIN takes one row of a key';
SELECT count() FROM fact AS f ANY INNER JOIN dim AS d ON f.dim_id = d.id
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT '-- the projection is not used: a filter, a join condition by a column that is not its key, an aggregate function of the other table';
SELECT d.name, sum(f.value) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id WHERE f.user_id % 2 = 0 GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT d.name, sum(f.value) FROM fact AS f INNER JOIN dim AS d ON f.user_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
SELECT d.name, sum(f.value * d.weight) FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

SELECT '-- some parts do not have the projection';
CREATE TABLE fact_mixed (ts DateTime('UTC'), dim_id UInt32, user_id UInt64, value UInt64) ENGINE = MergeTree ORDER BY (ts, user_id);
SYSTEM STOP MERGES fact_mixed;
INSERT INTO fact_mixed SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number * 600, number % 10, number, number FROM numbers(5000);
ALTER TABLE fact_mixed ADD PROJECTION by_dim (SELECT dim_id, toDate(ts), dim_id * 2, sum(value), count(), max(value) GROUP BY dim_id, toDate(ts), dim_id * 2);
INSERT INTO fact_mixed SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number * 600, number % 10, number, number FROM numbers(5000, 5000);

-- Only the part without the projection is read from the table: 5000 rows of 10000.
SELECT d.name, sum(f.value), count(), max(f.value) FROM fact_mixed AS f INNER JOIN dim AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1, max_rows_to_read = 6000;
SELECT sum(f.value), count(), max(f.value) FROM fact_mixed AS f INNER JOIN dim AS d ON f.dim_id = d.id WHERE d.name = 'absent'
SETTINGS force_optimize_projection = 1;
-- A stored expression is a key under the join for the rows of the part without the projection as well, if it cannot throw.
SELECT f.dim_id * 2 AS twice, d.name, sum(f.value), count() FROM fact_mixed AS f LEFT JOIN dim AS d ON f.dim_id = d.id
GROUP BY twice, d.name ORDER BY twice, d.name LIMIT 5 OFFSET 3
SETTINGS force_optimize_projection = 1;
-- `toDate` is not known to never throw, and for these rows it would be computed under the join: for the rows that the join removes too.
SELECT toDate(f.ts) AS day, d.name, sum(f.value) FROM fact_mixed AS f LEFT JOIN dim AS d ON f.dim_id = d.id GROUP BY day, d.name ORDER BY day, d.name
SETTINGS force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }

DROP TABLE fact;
DROP TABLE fact_mixed;
DROP TABLE dim;
