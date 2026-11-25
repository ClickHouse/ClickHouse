-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- `histogram_count`, `histogram_sum` and `histogram_avg` over native histogram samples: the count of the observations, their sum and
-- their mean (`sum / count` with the IEEE results of Prometheus) of the newest histogram of the selector's series within the lookback
-- window. A float sample newer than the histograms (or at the same timestamp) is the newest sample of the series, which the functions
-- skip as Prometheus does; a stale marker is absence. The function names are tokens of the PromQL grammar
-- (src/Parsers/Prometheus/grammar/PromQLLexer.g4), so the generated parser must include `histogram_avg`.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_v11;

CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_v11 ENGINE = TimeSeries SETTINGS version = 11, recent_samples_ttl_seconds = 0;

-- m: the kinds alternate, float samples at 100 and 120, integer histograms at 110 and 130 (two buckets of the samples table).
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'm', map('job', 'api'), [(toDateTime64(100, 3), 1.), (toDateTime64(120, 3), 2.)],
    CAST([(toDateTime64(110, 3), 3, 0.5, [(0, 3)]), (toDateTime64(130, 3), 4, 0.75, [(0, 4)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
-- h_float: a float histogram, its count is `count_float`.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_float', map('job', 'api'),
    CAST([(toDateTime64(100, 3), true, 5., 2.5, [(0, 2.5)])],
         'Array(Tuple(timestamp DateTime64(3), is_float Bool, sum Float64, count_float Float64, positive_float Array(Tuple(Int32, Float64))))');
-- h_nhcb: custom buckets.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_nhcb', map('job', 'api'),
    CAST([(toDateTime64(100, 3), -53, 15, 4.2, [(0, 1), (1, 2), (2, 4), (3, 8)], [0.1, 0.5, 1])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))');
-- h_stale: a histogram, then the stale marker (the NaN with the payload 0x7FF0000000000002 in `sum`).
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_stale', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 1, 1., [(0, 1)]), (toDateTime64(110, 3), 0, reinterpretAsFloat64(toUInt64(9218868437227405314)), [])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
-- f_only: float samples only.
INSERT INTO ts (metric_name, tags, samples) VALUES ('f_only', map('job', 'api'), [(toDateTime64(100, 3), 3.)]);
-- tie: a float sample and a histogram at the same timestamp.
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'tie', map('job', 'api'), [(toDateTime64(100, 3), 7.)],
    CAST([(toDateTime64(100, 3), 9, 9., [(0, 9)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
-- h_big: an integer count Float64 can't hold exactly (Prometheus evaluates the count as float64 too).
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_big', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 9007199254740993, 1., [(0, 9007199254740993)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
-- h_zero: no observations.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_zero', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 0, 0.)], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64))');
-- h_inf: no observations and a sum.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h_inf', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 0, 2.)], 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64))');
-- two: two series of one metric.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'two', map('job', 'a'),
    CAST([(toDateTime64(100, 3), 1, 10., [(0, 1)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))')
UNION ALL
SELECT 'two', map('job', 'b'),
    CAST([(toDateTime64(100, 3), 2, 20., [(0, 2)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
-- A table of an earlier version stores no histograms.
INSERT INTO ts_v11 (metric_name, tags, samples) VALUES ('m', map('job', 'api'), [(toDateTime64(100, 3), 1.)]);

SELECT '-- the newest sample decides: a histogram at 115 and 135, a float sample at 125';
SELECT tags, value FROM prometheusQuery(ts, 'histogram_count(m)', 115);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_sum(m)', 115);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_count(m)', 125);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_count(m)', 135);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_sum(m)', 135);
-- The bare selector returns the newest sample of either kind (see 05620_promql_selector_native_histograms): the histogram at 110, so `value` is NULL.
SELECT tags, value FROM prometheusQuery(ts, 'm', 115);

SELECT '-- a float histogram, custom buckets, a large integer count';
SELECT value FROM prometheusQuery(ts, 'histogram_count(h_float)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_sum(h_float)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_count(h_nhcb)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_sum(h_nhcb)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_count(h_big)', 100);

SELECT '-- a stale marker is absence';
SELECT value FROM prometheusQuery(ts, 'histogram_count(h_stale)', 105);
SELECT value FROM prometheusQuery(ts, 'histogram_count(h_stale)', 115);

SELECT '-- the float samples are skipped: a float-only series, and a float sample at the same timestamp as a histogram';
SELECT value FROM prometheusQuery(ts, 'histogram_count(f_only)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_count(tie)', 100);
SELECT tags, value FROM prometheusQuery(ts, 'tie', 100);

SELECT '-- modifiers of the selector, and expressions over the result';
SELECT value FROM prometheusQuery(ts, 'histogram_count(m offset 10s)', 125);
SELECT value FROM prometheusQuery(ts, 'histogram_count(m @ 115)', 1000);
-- With a fixed `@` the function is evaluated once and its result is repeated: a series whose newest sample is a float one gives
-- nothing at any time.
SELECT value FROM prometheusQuery(ts, 'histogram_count(f_only @ 100)', 1000);
SELECT value FROM prometheusQuery(ts, 'histogram_count(tie @ 100)', 1000);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_count(m) * 2', 115);
SELECT tags, value FROM prometheusQuery(ts, 'sum(histogram_count(two))', 100);
SELECT tags, value FROM prometheusQuery(ts, 'sum(histogram_sum(two))', 100);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_sum(two) / histogram_count(two)', 100);

SELECT '-- only an instant selector and a range function over a range selector come with the histograms of their series: over a table storing them any other argument is rejected';
SELECT value FROM prometheusQuery(ts, 'histogram_count(abs(m))', 115); -- { serverError NOT_IMPLEMENTED }
SELECT value FROM prometheusQuery(ts, 'histogram_count(sum(m))', 115); -- { serverError NOT_IMPLEMENTED }
SELECT value FROM prometheusQuery(ts, 'histogram_sum(last_over_time(m[1m:10s]))', 115); -- { serverError NOT_IMPLEMENTED }
SELECT value FROM prometheusQuery(ts, 'histogram_avg(sum(rate(m[1m])))', 115); -- { serverError NOT_IMPLEMENTED }
SELECT value FROM prometheusQuery(ts, 'histogram_count(histogram_count(m))', 115); -- { serverError NOT_IMPLEMENTED }

SELECT '-- a wrong number of arguments: the selector with a fixed `@` is repeated with its histograms before the arguments are checked';
SELECT value FROM prometheusQuery(ts, 'histogram_count(m @ 115, m)', 1000); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT '-- a table storing no histograms: nothing';
SELECT value FROM prometheusQuery(ts_v11, 'histogram_count(m)', 115);
SELECT value FROM prometheusQuery(ts_v11, 'histogram_count(abs(m))', 115);

SELECT '-- last_over_time over a range selector keeps the newest sample of either kind, the histogram at 110';
SELECT value FROM prometheusQuery(ts, 'histogram_count(last_over_time(m[1m]))', 115);

SELECT '-- range queries';
SELECT tags, samples FROM prometheusQueryRange(ts, 'histogram_count(m)', 100, 130, 10);
SELECT tags, samples FROM prometheusQueryRange(ts, 'histogram_count(m @ 115)', 100, 130, 10);
SELECT tags, samples FROM prometheusQueryRange(ts, 'histogram_sum(m)', 100, 130, 10);
SELECT tags, samples FROM prometheusQueryRange(ts, 'histogram_count(h_stale)', 100, 130, 10);
SELECT tags, samples FROM prometheusQueryRange(ts, 'm', 100, 130, 10);

SELECT '-- histogram_avg: the mean of the newest histogram; without observations nan, or inf if their sum is not 0';
SELECT tags, value FROM prometheusQuery(ts, 'histogram_avg(m)', 115);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_avg(m)', 125);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_avg(m)', 135);
SELECT value FROM prometheusQuery(ts, 'histogram_avg(h_float)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_avg(h_zero)', 100);
SELECT value FROM prometheusQuery(ts, 'histogram_avg(h_inf)', 100);
SELECT tags, value FROM prometheusQuery(ts, 'histogram_avg(two)', 100);
SELECT tags, samples FROM prometheusQueryRange(ts, 'histogram_avg(m)', 100, 130, 10);

DROP TABLE ts_v11;
DROP TABLE ts;
