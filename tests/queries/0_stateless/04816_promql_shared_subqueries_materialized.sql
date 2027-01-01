-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: the test asserts on the query plan shape (the number of reads of the samples table).

-- The SQL generated from a PromQL query may reference a named subquery more than once: the left side of `or`
-- feeds both the per-group presence-mask step and the final merge join, and the topk/bottomk/limitk operand grid
-- feeds both the group-selecting aggregation and the value-masking join. Such subqueries must be marked
-- AS MATERIALIZED and evaluated once, while subqueries referenced once must stay inlined and must not be materialized.
-- The tags of each selector are in a materialized CTE too, but it's filled while the query is planned, to use the primary key
-- of the samples, so the plans below show only the grids to materialize.

DROP TABLE IF EXISTS prometheus;

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;

CREATE TABLE prometheus ENGINE = TimeSeries;

-- 4 series of the metric `m`: hosts h1, h2 in dc=a and hosts h3, h4 in dc=b,
-- and 2 series of the metric `n`: host h5 in dc=a and host h6 in dc=b.
-- Series h4 has a gap at timestamps 110 and 120.
INSERT INTO prometheus (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1', 'dc', 'a'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 10), (toDateTime64(120, 3), 4), (toDateTime64(130, 3), 1)]),
    ('m', map('host', 'h2', 'dc', 'a'), [(toDateTime64(100, 3), 2), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 3), (toDateTime64(130, 3), 2)]),
    ('m', map('host', 'h3', 'dc', 'b'), [(toDateTime64(100, 3), 3), (toDateTime64(110, 3), 5), (toDateTime64(120, 3), 2), (toDateTime64(130, 3), 3)]),
    ('m', map('host', 'h4', 'dc', 'b'), [(toDateTime64(100, 3), 4), (toDateTime64(130, 3), 4)]),
    ('n', map('host', 'h5', 'dc', 'a'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 7), (toDateTime64(120, 3), 7), (toDateTime64(130, 3), 7)]),
    ('n', map('host', 'h6', 'dc', 'b'), [(toDateTime64(100, 3), 8), (toDateTime64(110, 3), 8), (toDateTime64(120, 3), 8), (toDateTime64(130, 3), 8)]),
    ('sparse_or_left', map('test_case', 'or'), [(toDateTime64(100, 3), 1), (toDateTime64(130, 3), 4)]),
    ('dense_or_right', map('test_case', 'or'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 7), (toDateTime64(120, 3), 7), (toDateTime64(130, 3), 7)]),
    ('dense_and_left', map('test_case', 'and'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 1), (toDateTime64(120, 3), 1), (toDateTime64(130, 3), 1)]),
    ('sparse_and_right', map('test_case', 'and'), [(toDateTime64(100, 3), 2), (toDateTime64(130, 3), 2)]),
    ('dense_unless_left', map('test_case', 'unless'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 1), (toDateTime64(120, 3), 1), (toDateTime64(130, 3), 1)]),
    ('sparse_unless_right', map('test_case', 'unless'), [(toDateTime64(100, 3), 2), (toDateTime64(130, 3), 2)]);

SELECT '-- or, range';
SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- or, range: identical result with materialization disabled';
-- the analyzer warns that MATERIALIZED is ignored with the setting disabled
SET send_logs_level = 'error';
SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10) ORDER BY tags SETTINGS enable_materialized_cte = 0;
SET send_logs_level = 'warning';

SELECT '-- topk(2), range';
SELECT * FROM prometheusQuery('prometheus', 'topk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(2), range: identical result with materialization disabled';
SET send_logs_level = 'error';
SELECT * FROM prometheusQuery('prometheus', 'topk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags SETTINGS enable_materialized_cte = 0;
SET send_logs_level = 'warning';

SELECT '-- sparse or preserves both sides at different steps';
SELECT count() AS series_count, sum(length(samples)) AS sample_count
FROM prometheusQuery(
    'prometheus',
    'last_over_time(sparse_or_left[10]) or on(test_case) last_over_time(dense_or_right[10])',
    start_time = 100, end_time = 130, step = 10);

SELECT '-- sparse and keeps only right-present steps';
SELECT count() AS series_count, sum(length(samples)) AS sample_count
FROM prometheusQuery(
    'prometheus',
    'last_over_time(dense_and_left[10]) and on(test_case) last_over_time(sparse_and_right[10])',
    start_time = 100, end_time = 130, step = 10);

SELECT '-- sparse unless keeps only right-absent steps';
SELECT count() AS series_count, sum(length(samples)) AS sample_count
FROM prometheusQuery(
    'prometheus',
    'last_over_time(dense_unless_left[10]) unless on(test_case) last_over_time(sparse_unless_right[10])',
    start_time = 100, end_time = 130, step = 10);

SELECT '-- empty left vector remains empty for and';
SELECT count() AS series_count
FROM prometheusQuery(
    'prometheus',
    'last_over_time(missing_metric[10]) and last_over_time(dense_and_left[10])',
    start_time = 100, end_time = 130, step = 10);

SELECT '-- empty right vector leaves unless left unchanged';
SELECT count() AS series_count, sum(length(samples)) AS sample_count
FROM prometheusQuery(
    'prometheus',
    'last_over_time(dense_unless_left[10]) unless last_over_time(missing_metric[10])',
    start_time = 100, end_time = 130, step = 10);

SELECT '-- or: the left side is evaluated once: two samples reads in total (left materialized + right inlined)';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));

SELECT '-- and uses a compact per-step presence mask';
SELECT countIf(explain LIKE '%groupBitOrForEach%') > 0 AS uses_presence_mask,
       countIf(explain LIKE '%countForEach%') = 0 AS avoids_count_aggregate
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) and last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));

SELECT '-- or uses a compact per-step presence mask';
SELECT countIf(explain LIKE '%groupBitOrForEach%') > 0 AS uses_presence_mask,
       countIf(explain LIKE '%countForEach%') = 0 AS avoids_count_aggregate
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));

SELECT '-- unless uses a compact per-step presence mask';
SELECT countIf(explain LIKE '%groupBitOrForEach%') > 0 AS uses_presence_mask,
       countIf(explain LIKE '%countForEach%') = 0 AS avoids_count_aggregate
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) unless last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));

SELECT '-- subqueries referenced once stay inlined: plain sum(rate(...)) reads the samples table once, no grid is materialized';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'sum(rate(m[20]))', start_time = 100, end_time = 130, step = 10));

SELECT '-- subqueries referenced once stay inlined: a binary operator reads each of its two operands once, no grid is materialized';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'sum by (dc) (m) / on (dc) count by (dc) (n)', time = 130));

SELECT '-- an operand repeated in a binary operator is converted once: the samples table is read once, its grid is materialized';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'sum by (dc) (m) / on (dc) count by (dc) (m)', time = 130));

SELECT '-- a repeated rate() is converted once: the samples table is read once, its grid is materialized';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'rate(m[20]) + rate(m[20])', start_time = 100, end_time = 130, step = 10));

SELECT '-- a rate() repeated under an aggregation, which removes `__name__`, and bare is also read once';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'rate(m[20]) / on (dc) group_left () max by (dc) (rate(m[20])) + rate(m[20])', start_time = 100, end_time = 130, step = 10));

-- Two grids are materialized: the one at the point 130 and its repetition over the range.
SELECT '-- a selector with `@` is read once, both where it is repeated over the range and under max(), which is repeated itself';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'm @ 130 * time() + m @ 130 + on () group_left () max(m @ 130)', start_time = 100, end_time = 130, step = 10));

SELECT '-- a selector repeated in both sides of `or` and in label functions is read once (`or` already materializes its left side)';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'max by (dc, w) (label_replace(m, "w", "$1", "host", "(.*)")) or label_join(m, "w", "/", "host")', time = 130));

-- The streaming topk plan reads its operand grid twice (the group-selecting aggregation and the join
-- masking the non-selected values), so the grid is materialized and the samples table is read once.
SELECT '-- topk: the operand grid is read by two steps, so it is materialized; one samples read';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'topk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10));

SELECT '-- or, range: the materialized left side is read inside an IN set built at runtime';
SELECT count() FROM numbers(5) WHERE number IN (SELECT length(samples) FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));
SELECT count() FROM system.one WHERE exists((SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10))) SETTINGS execute_exists_as_scalar_subquery = 0;
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT count() FROM numbers(5) WHERE number IN (SELECT length(samples) FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10)));

SELECT '-- explicitly disabling the setting restores the inlined plan: the left side of `or` is read twice again';
SET enable_materialized_cte = 0;
SET send_logs_level = 'error';
SELECT countIf(explain LIKE '%ReadFromMergeTree%.inner_id.samples.%') AS samples_table_reads,
       countIf(explain LIKE '%MaterializingCTE (%') AS materialized_grids
FROM (EXPLAIN SELECT * FROM prometheusQuery('prometheus', 'last_over_time(m[10]) or last_over_time(n[10])', start_time = 100, end_time = 130, step = 10));
SET send_logs_level = 'warning';

DROP TABLE prometheus;
