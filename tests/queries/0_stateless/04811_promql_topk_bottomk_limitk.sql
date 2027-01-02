-- Tags: no-fasttest, no-msan, long
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Tests the PromQL aggregation operators topk/bottomk/limitk end to end: the streaming plan built around the
-- timeSeries{TopK,BottomK,LimitK}Masks aggregate functions (the functions themselves are tested
-- in 04811_aggregate_functions_timeseries_topk_bottomk_limitk).

DROP TABLE IF EXISTS prometheus;

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;

CREATE TABLE prometheus ENGINE = TimeSeries;

-- 4 series of the metric `m`: hosts h1, h2 in dc=a and hosts h3, h4 in dc=b.
-- Series h4 has a gap at timestamps 110 and 120, and series h1 ends with a NaN sample at timestamp 140.
INSERT INTO prometheus (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1', 'dc', 'a'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 10), (toDateTime64(120, 3), 4), (toDateTime64(130, 3), 1), (toDateTime64(140, 3), nan)]),
    ('m', map('host', 'h2', 'dc', 'a'), [(toDateTime64(100, 3), 2), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 3), (toDateTime64(130, 3), 2)]),
    ('m', map('host', 'h3', 'dc', 'b'), [(toDateTime64(100, 3), 3), (toDateTime64(110, 3), 5), (toDateTime64(120, 3), 2), (toDateTime64(130, 3), 3)]),
    ('m', map('host', 'h4', 'dc', 'b'), [(toDateTime64(100, 3), 4), (toDateTime64(130, 3), 4)]);

-- Metric `g` has two buckets whose values overlap at timestamp 130.
-- dc=a holds 100 and 1. dc=b holds 50 and 49.
INSERT INTO prometheus (metric_name, tags, samples) VALUES
    ('g', map('host', 'h1', 'dc', 'a'), [(toDateTime64(130, 3), 100)]),
    ('g', map('host', 'h2', 'dc', 'a'), [(toDateTime64(130, 3), 1)]),
    ('g', map('host', 'h3', 'dc', 'b'), [(toDateTime64(130, 3), 50)]),
    ('g', map('host', 'h4', 'dc', 'b'), [(toDateTime64(130, 3), 49)]);

SELECT '-- topk(2), range';
SELECT * FROM prometheusQuery('prometheus', 'topk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- bottomk(2), range';
SELECT * FROM prometheusQuery('prometheus', 'bottomk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(1) by (dc), range';
SELECT * FROM prometheusQuery('prometheus', 'topk(1, last_over_time(m[10])) by (dc)', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- bottomk(1) without (host), range';
SELECT * FROM prometheusQuery('prometheus', 'bottomk(1, last_over_time(m[10])) without (host)', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- limitk(2), range';
SELECT * FROM prometheusQuery('prometheus', 'limitk(2, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- limitk(10): k > number of series, range';
SELECT * FROM prometheusQuery('prometheus', 'limitk(10, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(0) and clamped negative k, range';
SELECT * FROM prometheusQuery('prometheus', 'topk(0, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT * FROM prometheusQuery('prometheus', 'topk(-3, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(10): k > number of series, range';
SELECT * FROM prometheusQuery('prometheus', 'topk(10, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(time() / 10 - 9): k depending on the evaluation time, range';
SELECT * FROM prometheusQuery('prometheus', 'topk(time() / 10 - 9, last_over_time(m[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY tags;
SELECT '-- topk(2), instant';
SELECT * FROM prometheusQuery('prometheus', 'topk(2, m)', time = 130) ORDER BY tags;
SELECT '-- topk(scalar(count(m)) - 2): k from a scalar subquery, instant';
SELECT * FROM prometheusQuery('prometheus', 'topk(scalar(count(m)) - 2, m)', time = 130) ORDER BY tags;
SELECT '-- bottomk(2), instant';
SELECT * FROM prometheusQuery('prometheus', 'bottomk(2, m)', time = 130) ORDER BY tags;
SELECT '-- limitk(2), instant';
SELECT * FROM prometheusQuery('prometheus', 'limitk(2, m)', time = 130) ORDER BY tags;
SELECT '-- NaN is chosen after any non-NaN value, instant at 140 where h1 is NaN';
SELECT * FROM prometheusQuery('prometheus', 'topk(3, m)', time = 140) ORDER BY tags;
SELECT * FROM prometheusQuery('prometheus', 'topk(4, m)', time = 140) ORDER BY tags;
SELECT * FROM prometheusQuery('prometheus', 'bottomk(1, m)', time = 140) ORDER BY tags;
SELECT '-- ordered instant topk';
SELECT * FROM prometheusQuery('prometheus', 'topk(3, m)', time = 130);
SELECT '-- ordered instant topk with parentheses';
SELECT * FROM prometheusQuery('prometheus', 'topk((3), (m))', time = 130);
SELECT '-- ordered instant topk with fewer series than k';
SELECT * FROM prometheusQuery('prometheus', 'topk(5, m{dc="b"})', time = 130);
SELECT '-- ordered instant bottomk';
SELECT * FROM prometheusQuery('prometheus', 'bottomk(3, m)', time = 130);
SELECT '-- ordered instant bottomk by one group';
SELECT * FROM prometheusQuery('prometheus', 'bottomk by (dc) (2, m{dc="a"})', time = 130);
SELECT '-- ordered instant topk with NaN last';
SELECT * FROM prometheusQuery('prometheus', 'topk(4, m)', time = 140);
SELECT '-- ordered instant bottomk with NaN last';
SELECT * FROM prometheusQuery('prometheus', 'bottomk(4, m)', time = 140);
SELECT '-- ordered instant topk with k above the series count';
SELECT * FROM prometheusQuery('prometheus', 'topk(9999999999, m)', time = 140);
SELECT '-- ordered instant topk with scalar k';
SELECT * FROM prometheusQuery('prometheus', 'topk(scalar(count(m)) - 1, m)', time = 130);
SELECT '-- ordered instant topk by (dc) keeps overlapping buckets contiguous';
SELECT * FROM prometheusQuery('prometheus', 'topk by (dc) (2, g)', time = 130);
SELECT '-- ordered instant bottomk without (host) keeps overlapping buckets contiguous';
SELECT * FROM prometheusQuery('prometheus', 'bottomk without (host) (2, g)', time = 130);
SELECT '-- topk of a metric which matches no series';
SELECT * FROM prometheusQuery('prometheus', 'topk(2, nonexistent)', time = 130) ORDER BY tags;
SELECT '-- k = +Inf is an error';
SELECT * FROM prometheusQuery('prometheus', 'topk(+Inf, m)', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
-- A constant k is checked when the query is built, a k computed from data when the query runs.
SELECT * FROM prometheusQuery('prometheus', 'topk(1 / 0, m)', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('prometheus', 'topk(scalar(count(m)) / 0, m)', time = 130); -- { serverError CANNOT_CONVERT_TYPE }

SELECT '-- a tie is decided by the tags, not by the order of insertion';
INSERT INTO prometheus (metric_name, tags, samples) VALUES ('t', map('host', 'h2'), [(toDateTime64(130, 3), 7)]);
INSERT INTO prometheus (metric_name, tags, samples) VALUES ('t', map('host', 'h1'), [(toDateTime64(130, 3), 7)]);
SELECT * FROM prometheusQuery('prometheus', 'topk(1, t)', time = 130);
SELECT * FROM prometheusQuery('prometheus', 'bottomk(1, t)', time = 130);
TRUNCATE TABLE prometheus;
INSERT INTO prometheus (metric_name, tags, samples) VALUES ('t', map('host', 'h1'), [(toDateTime64(130, 3), 7)]);
INSERT INTO prometheus (metric_name, tags, samples) VALUES ('t', map('host', 'h2'), [(toDateTime64(130, 3), 7)]);
SELECT * FROM prometheusQuery('prometheus', 'topk(1, t)', time = 130);
SELECT * FROM prometheusQuery('prometheus', 'bottomk(1, t)', time = 130);

DROP TABLE prometheus;
