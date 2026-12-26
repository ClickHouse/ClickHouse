-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Checks that the PromQL aggregation `quantile` counts NaN samples like Prometheus does:
-- NaN sorts before every number, so a low level lands on it.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- aggregators.test, the load block of `data{test="NaN sample"}`: one sample each at time 0.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('data', {'test': 'NaN sample', 'point': 'a'}, [(0, 0)]),
    ('data', {'test': 'NaN sample', 'point': 'b'}, [(0, 1)]),
    ('data', {'test': 'NaN sample', 'point': 'c'}, [(0, nan)]);

-- aggregators.test, the load block of `foo`: the level, one sample every 10 seconds.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('foo', {}, [(0, 0), (10, 1), (20, 0), (30, 1), (40, 0), (50, 1), (60, 0.8)]);


-- The data of the infinity cases of aggregators.test. Upstream calls the metric `data` too, after a `clear`.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('inf_data', {'test': 'finite before +Inf', 'point': 'a'}, [(0, 1)]),
    ('inf_data', {'test': 'finite before +Inf', 'point': 'b'}, [(0, 2)]),
    ('inf_data', {'test': 'finite before +Inf', 'point': 'c'}, [(0, inf)]),
    ('inf_data', {'test': 'finite after -Inf', 'point': 'a'}, [(0, -inf)]),
    ('inf_data', {'test': 'finite after -Inf', 'point': 'b'}, [(0, 2)]),
    ('inf_data', {'test': 'finite after -Inf', 'point': 'c'}, [(0, 3)]),
    ('inf_data', {'test': 'positive infinity', 'point': 'a'}, [(0, 1)]),
    ('inf_data', {'test': 'positive infinity', 'point': 'b'}, [(0, inf)]),
    ('inf_data', {'test': 'negative infinity', 'point': 'a'}, [(0, -inf)]),
    ('inf_data', {'test': 'mixed infinities', 'point': 'a'}, [(0, -inf)]),
    ('inf_data', {'test': 'mixed infinities', 'point': 'b'}, [(0, inf)]);

-- Not from the Prometheus test files; the expected values are from a run of Prometheus 3.16.0.
-- Values at the limits of a number, where the form of the weighted mix decides the result.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('limit_data', {'test': 'opposite limits', 'point': 'a'}, [(0, -1.7e308)]),
    ('limit_data', {'test': 'opposite limits', 'point': 'b'}, [(0, 1.7e308)]),
    ('limit_data', {'test': 'finite before two +Inf', 'point': 'a'}, [(0, 1)]),
    ('limit_data', {'test': 'finite before two +Inf', 'point': 'b'}, [(0, inf)]),
    ('limit_data', {'test': 'finite before two +Inf', 'point': 'c'}, [(0, inf)]);

-- Not from the Prometheus test files; the expected values are from a run of Prometheus 3.16.0.
-- `g{point="a"}` has no sample before 20, `g{point="b"}` is always NaN, and the level `lvl` is below 0, above 1,
-- NaN and valid, one after the other.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('g', {'point': 'a'}, [(20, 3), (30, 4)]),
    ('g', {'point': 'b'}, [(0, nan), (10, nan), (20, nan), (30, nan)]),
    ('g', {'point': 'c'}, [(0, 5), (10, 6), (20, 7), (30, 8)]),
    ('lvl', {}, [(0, -1), (10, 2), (20, nan), (30, 0.5)]);

-- The values are NaN, 0, 1 in the order of Prometheus, and the level 0.2 points between NaN and 0.
SELECT '-- NaN sample, low level';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0.2, data)', 60) ORDER BY ALL;

-- The level 0.8 points between 0 and 1, at 0.6. Skipping the NaN would give 0.8.
SELECT '-- NaN sample, high level';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0.8, data)', 60) ORDER BY ALL;

-- The first and the last level point at a value exactly: the NaN and the 1.
SELECT '-- NaN sample, levels 0 and 1';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0, data)', 60) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(1, data)', 60) ORDER BY ALL;

-- `foo` is 0.8 at 60.
SELECT '-- level from a series';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(scalar(foo), data)', 60) ORDER BY ALL;

-- The level is 0, 1, 0, 1, 0, 1, 0.8: the NaN, the 1, and at the end the value between 0 and 1.
SELECT '-- level changes per step';
SELECT tags, arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples) AS samples
FROM prometheusQueryRange(ts, 'quantile without(point)(scalar(foo), data)', 0, 60, 10) ORDER BY ALL;

-- A NaN level gives NaN, whatever the values are.
SELECT '-- NaN level';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(NaN, data)', 60) ORDER BY ALL;

-- A level that points at a value exactly returns that value, also next to an infinite value: a weighted sum of
-- the two would be `inf * 0`, which is NaN. Between two infinite values of different signs the result is NaN.
SELECT '-- infinite values';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0.5, inf_data)', 0) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(1, inf_data{test="positive infinity"})', 0) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0, inf_data{test="negative infinity"})', 0) ORDER BY ALL;

-- Between two values the result is `lower * (1 - weight) + upper * weight`, like in Prometheus.
-- The form `lower + weight * (upper - lower)` would overflow to +Inf between the two limits, and give NaN
-- (`inf - inf`) between the two infinite values.
SELECT '-- weighted mix at the limits';
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0.5, limit_data{test="opposite limits"})', 0) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile without(point)(0.75, limit_data{test="finite before two +Inf"})', 0) ORDER BY ALL;

-- A level below 0 gives -Inf, a level above 1 gives +Inf and a NaN level gives NaN, whatever the values are.
-- At 30 the level is 0.5 and the values are NaN, 4, 8.
SELECT '-- level out of range per step';
SELECT tags, value FROM prometheusQuery(ts, 'quantile(scalar(lvl), g)', 0) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(scalar(lvl), g)', 10) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(scalar(lvl), g)', 20) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(scalar(lvl), g)', 30) ORDER BY ALL;
SELECT tags, arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples) AS samples
FROM prometheusQueryRange(ts, 'quantile(scalar(lvl), g)', 0, 30, 10) ORDER BY ALL;

-- The same for a level written in the query: above 1 and below 0.
SELECT '-- constant level out of range';
SELECT tags, value FROM prometheusQuery(ts, 'quantile(2, g)', 30) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(-1, g)', 30) ORDER BY ALL;

-- At 10 the series `g{point="a"}` has no sample yet, so only NaN and 6 are counted: a series without a value
-- is not a NaN and not a 0. At 30 it has the value 4, and the values are NaN, 4, 8.
SELECT '-- series without a sample';
SELECT tags, value FROM prometheusQuery(ts, 'quantile(0.5, g)', 10) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(1, g)', 10) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'quantile(0.5, g)', 30) ORDER BY ALL;

-- Every group has one value, which is the result at any level, also when it is NaN.
SELECT '-- groups of one series';
SELECT tags, value FROM prometheusQuery(ts, 'quantile by (point) (0.5, g)', 30) ORDER BY ALL;

DROP TABLE ts;
