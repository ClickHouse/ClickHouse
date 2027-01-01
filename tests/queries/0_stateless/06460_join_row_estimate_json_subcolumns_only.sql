-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- A join side that reads only subcolumns of a JSON column loads statistics of no column.
-- The side must still get a row estimate from the row count of the parts and the default factors,
-- otherwise its size is unknown and the join order optimizer may hash the large table.

SET enable_analyzer = 1;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_hash_table_stats_for_join_reordering = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;

CREATE TABLE t1 (k String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t2 (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;

INSERT INTO t1 SELECT toString(number * 10) FROM numbers(100);
INSERT INTO t2 SELECT number, concat('{"k":"', toString(number), '","b":["b"]}') FROM numbers(10000);

SELECT 'only JSON subcolumns are read';
SELECT
    countIf(explain LIKE '%no_stats%') AS sides_without_estimate,
    countIf(explain LIKE '%Join: t2[%⋈ t1[100]%') AS small_table_is_build_side
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
);

SELECT 'a column with statistics is read too';
SELECT
    countIf(explain LIKE '%no_stats%') AS sides_without_estimate,
    countIf(explain LIKE '%Join: t2[%⋈ t1[100]%') AS small_table_is_build_side
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count(), sum(t2.id) FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
);

SELECT 'the estimate is the same in both cases';
SELECT uniqExact(extract(explain, 't2\\[(\\d+)\\]'))
FROM
(
    SELECT explain FROM
    (
        EXPLAIN keep_logical_steps = 1
        SELECT count() FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
    )
    WHERE explain LIKE '%Join: %'
    UNION ALL
    SELECT explain FROM
    (
        EXPLAIN keep_logical_steps = 1
        SELECT count(), sum(t2.id) FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
    )
    WHERE explain LIKE '%Join: %'
);

SELECT count() FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x']);

-- Without statistics in the parts there is still no estimate. It is shown as `t2[no_stats~?]` or as `t2`.
-- The table is large, because the row count of a small table can be taken as its estimate.
DROP TABLE t2;
CREATE TABLE t2 (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO t2 SELECT number, '{"k":"1","b":["b"]}' FROM numbers(60000);

SELECT 'no statistics in the parts';
SELECT countIf(explain LIKE '%Join: %' AND NOT match(explain, 't2\\[(no_stats~)?[0-9]')) AS joins_without_row_count
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
);

-- The same when the table declares statistics, but its parts were written before that.
ALTER TABLE t2 ADD STATISTICS id TYPE basic;

SELECT 'statistics are declared but not in the parts';
SELECT countIf(explain LIKE '%Join: %' AND NOT match(explain, 't2\\[(no_stats~)?[0-9]')) AS joins_without_row_count
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON CAST(t2.j.k, 'Nullable(String)') = t1.k AND hasAny(t2.j.b, ['b', 'x'])
);

DROP TABLE t1;
DROP TABLE t2;
