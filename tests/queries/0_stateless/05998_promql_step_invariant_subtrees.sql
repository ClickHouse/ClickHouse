-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
--
-- A subtree whose value is the same at every step, e.g. one reading its samples with a fixed `@`, is evaluated at a single
-- step and its result is repeated over the grid of the parent which needs it. The expected values match Prometheus 3.16.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- One sample a minute in [0, 600]: `x` is constant, `c` is a counter growing by 1 (a="1") and 2 (a="2") per second,
-- and `k` is 1 until 120 and 2 from 180 on.
INSERT INTO ts (metric_name, tags, samples)
SELECT 'x', map('a', toString(number + 1)), arrayMap(i -> (toDateTime64(i * 60, 3), toFloat64(number + 1)), range(11))
FROM numbers(2);

INSERT INTO ts (metric_name, tags, samples)
SELECT 'c', map('a', toString(number + 1)), arrayMap(i -> (toDateTime64(i * 60, 3), toFloat64(i * 60 * (number + 1))), range(11))
FROM numbers(2);

INSERT INTO ts (metric_name, tags, samples)
SELECT 'k', CAST(map(), 'Map(String, String)'), arrayMap(i -> (toDateTime64(i * 60, 3), if(i < 3, 1., 2.)), range(11));

SELECT '-- the whole query is step-invariant';
SELECT tags, samples FROM prometheusQuery(ts, 'sum(rate(c[5m] @ end()))', start_time = 360, end_time = 600, step = 60);

-- Prometheus evaluates a step-invariant aggregation once, the parameter included, so `k` is read at the first step only.
SELECT '-- the parameter of a step-invariant aggregation is read at the first step: k = 1 at 60';
SELECT tags, samples FROM prometheusQuery(ts, 'topk(scalar(k), x @ 600)', start_time = 60, end_time = 300, step = 60);
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'count_over_time(topk(scalar(k), x @ 600)[5m:1m])', time = 300);

-- Repeating the result of the root must keep the order given by `sort_desc` and `topk`.
SELECT '-- the order of an instant query whose root is step-invariant';
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'sort_desc(x @ 100)', time = 200);
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'topk(2, x @ 100)', time = 200);

SELECT '-- a constant vector next to a step-invariant operand';
SELECT tags, samples FROM prometheusQuery(ts, 'sum(x @ 100) or vector(0)', start_time = 60, end_time = 180, step = 60);
SELECT tags, samples FROM prometheusQuery(ts, 'sum(y @ 100) or vector(0)', start_time = 60, end_time = 180, step = 60);

-- `clamp` with the minimum above the maximum is known to be empty before the query runs.
SELECT '-- a step-invariant operand which is known to be empty';
SELECT tags, samples FROM prometheusQuery(ts, 'x + clamp(x @ 100, 2, 1)', start_time = 60, end_time = 180, step = 60);
SELECT tags, samples FROM prometheusQuery(ts, 'clamp(x @ 100, 2, 1)', start_time = 60, end_time = 180, step = 60);
-- The comparison gets the empty operand, evaluated at the first step only, and `or` must still return `x` at every step.
SELECT tags, samples FROM prometheusQuery(ts, '(clamp(x @ 100, 2, 1) > x) or x', start_time = 60, end_time = 180, step = 60) ORDER BY ALL;

SELECT '-- a step-invariant expression of a subquery is repeated over the grid of the subquery';
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'count_over_time((x @ 100)[5m:1m])', time = 300) ORDER BY ALL;

SELECT '-- timestamp() of a selector with a fixed @ returns the timestamp of the sample read at the @ time';
SELECT tags, samples FROM prometheusQuery(ts, 'timestamp(x @ 130)', start_time = 60, end_time = 180, step = 60) ORDER BY ALL;

SELECT '-- a step-invariant operand of an operator which varies';
SELECT tags, samples FROM prometheusQuery(ts, 'x * x @ 600', start_time = 60, end_time = 180, step = 60) ORDER BY ALL;

DROP TABLE ts;
