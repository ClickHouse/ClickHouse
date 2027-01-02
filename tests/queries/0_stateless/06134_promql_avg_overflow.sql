-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Tests that the PromQL aggregation `avg` and the function `avg_over_time` return a finite average when the sum of
-- the values does not fit into `Float64`, like Prometheus does. The average of such values is itself a normal number,
-- so a result of `inf` or `-inf` would be wrong. A sum of the same values must still overflow.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The data is taken from the Prometheus test files `aggregators.test` and `functions.test`, where samples are 10 seconds
-- apart and start at 0. The value 9.988465674311579e+307 is more than half of the largest `Float64`, so the sum of two
-- such values overflows, while their average does not.

-- Every `data` series has one sample, at 0. They are read at 60, within the lookback period.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('data', map('test', 'ten', 'point', 'a'), [(toDateTime64(0, 3), 8.0)]),
    ('data', map('test', 'ten', 'point', 'b'), [(toDateTime64(0, 3), 10.0)]),
    ('data', map('test', 'ten', 'point', 'c'), [(toDateTime64(0, 3), 12.0)]),
    ('data', map('test', 'mixed', 'point', 'a'), [(toDateTime64(0, 3), 2.0)]),
    ('data', map('test', 'mixed', 'point', 'b'), [(toDateTime64(0, 3), 8.0)]),
    ('data', map('test', 'mixed', 'point', 'c'), [(toDateTime64(0, 3), 1e100)]),
    ('data', map('test', 'mixed', 'point', 'd'), [(toDateTime64(0, 3), -1e100)]),
    ('data', map('test', 'big', 'point', 'a'), [(toDateTime64(0, 3), 9.988465674311579e+307)]),
    ('data', map('test', 'big', 'point', 'b'), [(toDateTime64(0, 3), 9.988465674311579e+307)]),
    ('data', map('test', 'big', 'point', 'c'), [(toDateTime64(0, 3), 9.988465674311579e+307)]),
    ('data', map('test', 'big', 'point', 'd'), [(toDateTime64(0, 3), 9.988465674311579e+307)]),
    ('data', map('test', '-big', 'point', 'a'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', '-big', 'point', 'b'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', '-big', 'point', 'c'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', '-big', 'point', 'd'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', 'bigzero', 'point', 'a'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', 'bigzero', 'point', 'b'), [(toDateTime64(0, 3), -9.988465674311579e+307)]),
    ('data', map('test', 'bigzero', 'point', 'c'), [(toDateTime64(0, 3), 9.988465674311579e+307)]),
    ('data', map('test', 'bigzero', 'point', 'd'), [(toDateTime64(0, 3), 9.988465674311579e+307)]);

-- These series have no labels. They are read at 55 with a [1m] window, which holds all their samples.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('metric8', map(), [(toDateTime64(0, 3), 9.988465674311579e+307), (toDateTime64(10, 3), 9.988465674311579e+307)]),
    ('metric9', map(), [(toDateTime64(0, 3), -9.988465674311579e+307), (toDateTime64(10, 3), -9.988465674311579e+307), (toDateTime64(20, 3), -9.988465674311579e+307)]),
    ('metric10', map(), [(toDateTime64(0, 3), -9.988465674311579e+307), (toDateTime64(10, 3), 9.988465674311579e+307)]);

-- The average of three small values.
SELECT '-- avg(data{test="ten"})';
SELECT tags, value FROM prometheusQuery(ts, 'avg(data{test="ten"})', time = 60) ORDER BY ALL;

-- Two small values beside a very large and a very small one, which cancel each other. The sum fits, but a plain
-- sum loses the small values next to the large one, and the result would be 0 or 2.5 depending on the order.
SELECT '-- avg(data{test="mixed"})';
SELECT tags, value FROM prometheusQuery(ts, 'avg(data{test="mixed"})', time = 60) ORDER BY ALL;

-- The sum of the four values overflows, the average does not.
SELECT '-- avg(data{test="big"})';
SELECT tags, value FROM prometheusQuery(ts, 'avg(data{test="big"})', time = 60) ORDER BY ALL;

-- The same with negative values.
SELECT '-- avg(data{test="-big"})';
SELECT tags, value FROM prometheusQuery(ts, 'avg(data{test="-big"})', time = 60) ORDER BY ALL;

-- Two large negative and two large positive values, the average is 0. The sum of the two negative values overflows
-- before the positive values are added.
SELECT '-- avg(data{test="bigzero"})';
SELECT tags, value FROM prometheusQuery(ts, 'avg(data{test="bigzero"})', time = 60) ORDER BY ALL;

-- A group that overflows does not affect the other groups.
SELECT '-- avg by (test) (data)';
SELECT tags, value FROM prometheusQuery(ts, 'avg by (test) (data)', time = 60) ORDER BY ALL;

-- The sum of the two samples overflows, the average does not.
SELECT '-- avg_over_time(metric8[1m])';
SELECT tags, value FROM prometheusQuery(ts, 'avg_over_time(metric8[1m])', time = 55) ORDER BY ALL;

-- The same with three negative samples.
SELECT '-- avg_over_time(metric9[1m])';
SELECT tags, value FROM prometheusQuery(ts, 'avg_over_time(metric9[1m])', time = 55) ORDER BY ALL;

-- A large negative and a large positive sample, the average is 0.
SELECT '-- avg_over_time(metric10[1m])';
SELECT tags, value FROM prometheusQuery(ts, 'avg_over_time(metric10[1m])', time = 55) ORDER BY ALL;

-- Only the average is protected from the overflow: a sum is still infinite, like in Prometheus.
SELECT '-- sum(data{test="big"}) and sum_over_time(metric8[1m])';
SELECT tags, value FROM prometheusQuery(ts, 'sum(data{test="big"})', time = 60) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'sum_over_time(metric8[1m])', time = 55) ORDER BY ALL;

-- The [20s] window holds the sample at 0, then the samples at 0 and 10, then at 10 and 20, then at 20, and is empty
-- at 40, so samples both enter and leave the window between the steps.
SELECT '-- avg_over_time(metric9[20s]), range query';
SELECT tags, arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples) AS samples
FROM prometheusQuery(ts, 'avg_over_time(metric9[20s])', start_time = 0, end_time = 40, step = 10) ORDER BY ALL;

DROP TABLE ts;
