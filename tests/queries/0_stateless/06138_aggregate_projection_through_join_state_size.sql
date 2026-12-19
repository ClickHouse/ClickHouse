-- An aggregate projection of a table under a JOIN is chosen over the table by the number of marks to read.
-- It is a measure of the work when the states of the aggregate functions have a fixed size (`sum`, `count`, `max`).
-- A state of `uniq` can be as large as the rows it stands for, and its size is not estimated, so for such a function
-- the projection is read under a join only with `prefer_optimize_projection` or `force_optimize_projection`.

SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_use_projections = 1, optimize_use_aggregate_projections_through_join = 1,
    query_plan_use_new_logical_join_step = 1, join_use_nulls = 0, max_rows_to_group_by = 0,
    prefer_optimize_projection = 0, force_optimize_projection = 0;

DROP TABLE IF EXISTS fact_states;
DROP TABLE IF EXISTS dim_states;

CREATE TABLE fact_states
(
    dim_id UInt32,
    user_id UInt64,
    value UInt64,
    PROJECTION by_dim (SELECT dim_id, sum(value), max(value), uniq(user_id) GROUP BY dim_id)
)
ENGINE = MergeTree ORDER BY user_id;

CREATE TABLE dim_states (id UInt32, name String) ENGINE = MergeTree ORDER BY id;

INSERT INTO fact_states SELECT number % 10, number % 100, number FROM numbers(10000);
INSERT INTO dim_states SELECT number, 'name' || toString(number % 3) FROM numbers(8);

SELECT '-- states of a fixed size: the projection is read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_dim)%') FROM
(
    EXPLAIN SELECT d.name, sum(f.value), max(f.value) FROM fact_states AS f INNER JOIN dim_states AS d ON f.dim_id = d.id GROUP BY d.name
);

SELECT '-- a state of uniq: the table is read, unless the projection is preferred';
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_dim)%') FROM
(
    EXPLAIN SELECT d.name, sum(f.value), uniq(f.user_id) FROM fact_states AS f INNER JOIN dim_states AS d ON f.dim_id = d.id GROUP BY d.name
);
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_dim)%') FROM
(
    EXPLAIN SELECT d.name, sum(f.value), uniq(f.user_id) FROM fact_states AS f INNER JOIN dim_states AS d ON f.dim_id = d.id GROUP BY d.name
    SETTINGS prefer_optimize_projection = 1
);

SELECT '-- the same result from the table and from the projection';
SELECT d.name, sum(f.value), uniq(f.user_id) FROM fact_states AS f INNER JOIN dim_states AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name;
SELECT d.name, sum(f.value), uniq(f.user_id) FROM fact_states AS f INNER JOIN dim_states AS d ON f.dim_id = d.id GROUP BY d.name ORDER BY d.name
SETTINGS force_optimize_projection = 1;

DROP TABLE fact_states;
DROP TABLE dim_states;
