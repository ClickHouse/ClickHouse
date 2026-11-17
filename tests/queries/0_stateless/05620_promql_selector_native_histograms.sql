-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- A query consisting of a selector or a range selector alone, possibly with `offset` and `@` modifiers, returns the native histogram
-- samples of the selected series in the column `histogram` of an instant vector and `histograms` of a range vector (see
-- selectorRequestsHistograms in fromSelector.cpp and finalizeSQL.cpp). An instant vector row whose newest sample is a histogram has it in
-- `histogram` and `value` NULL, a row whose newest sample is a float has `histogram` NULL; a range vector row has the histograms of the
-- series on the grid next to its float samples, or the raw samples of the window for a range selector. The newest sample of either kind wins at a grid point; a stale histogram (the
-- stale marker in `sum`) hides the older samples and yields nothing, as a stale float value does.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- `h`: integer histograms at 100 and 120 (the second one gets the hint "no reset" on insert); `f`: a float histogram at 100;
-- `mixed`: float samples at 100 and 130 and a histogram at 110; `m`: float samples only; `stale`: a histogram at 100 and a stale marker at 110.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 0, 0.001, 1.5, 3, 1, [(0, 2)], []), (toDateTime64(120, 3), 0, 0.001, 4.5, 6, 1, [(0, 2), (1, 2)], [(1, 1)])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64,
                      positive_int Array(Tuple(Int32, Int64)), negative_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'f', map('job', 'api'),
    CAST([(toDateTime64(100, 3), true, 1, 0.001, 2, 2.5, 0.5, [(0, 2)])],
         'Array(Tuple(timestamp DateTime64(3), is_float Bool, schema Int8, zero_threshold Float64, sum Float64, count_float Float64,
                      zero_count_float Float64, positive_float Array(Tuple(Int32, Float64))))');
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'mixed', map('job', 'api'), [(toDateTime64(100, 3), 1.), (toDateTime64(130, 3), 2.)],
    CAST([(toDateTime64(110, 3), 0.25, 1, [(0, 1)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('job', 'api'), [(toDateTime64(100, 3), 1.), (toDateTime64(110, 3), 2.)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'stale', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 1., 1, [(0, 1)]), (toDateTime64(110, 3), reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, [])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

SELECT '-- instant vector: a histogram row has value NULL and the histogram in the column `histogram`';
SELECT * FROM prometheusQuery(ts, 'h', 125);
SELECT * FROM prometheusQuery(ts, 'f', 125);

SELECT '-- the newest sample of either kind wins: the histogram at 110 over the float sample at 100, the float sample at 130 over the histogram';
SELECT * FROM prometheusQuery(ts, 'mixed', 115);
SELECT * FROM prometheusQuery(ts, 'mixed', 135);

SELECT '-- all series at 125, sorted by tags: a float-only series has histogram NULL, the stale series yields no row';
SELECT * FROM prometheusQuery(ts, '{job="api"}', 125);

SELECT '-- a stale histogram hides the older histogram; before the marker the histogram is returned';
SELECT * FROM prometheusQuery(ts, 'stale', 115);
SELECT * FROM prometheusQuery(ts, 'stale', 105);

SELECT '-- offset and @ modifiers belong to the selector: the timestamp is the evaluation time';
SELECT * FROM prometheusQuery(ts, 'h offset 10s', 115);
SELECT * FROM prometheusQuery(ts, 'h @ 125', 1000);

SELECT '-- range vector: the histograms of the series on the grid next to its float samples';
SELECT * FROM prometheusQueryRange(ts, 'h', 100, 130, 10);
SELECT * FROM prometheusQueryRange(ts, 'mixed', 100, 130, 10);
SELECT * FROM prometheusQueryRange(ts, 'm', 100, 110, 10);
SELECT * FROM prometheusQueryRange(ts, 'stale', 100, 120, 10);
SELECT * FROM prometheusQueryRange(ts, 'h @ 125', 100, 110, 10);

SELECT '-- a range selector alone returns the raw samples of both kinds in the window, stale markers left out';
SELECT * FROM prometheusQuery(ts, 'h[1m]', 125);
SELECT * FROM prometheusQuery(ts, 'mixed[1m]', 135);
SELECT * FROM prometheusQuery(ts, 'm[1m]', 115);
SELECT * FROM prometheusQuery(ts, 'stale[1m]', 115);
SELECT * FROM prometheusQuery(ts, 'h[1m] offset 10s', 135);

-- Intended until the functions handle histograms (see the native histograms section of
-- docs/concepts/features/connect-to-clickhouse/prometheus/index.mdx): any other function or operator evaluates the float samples only, so
-- `abs(mixed)` returns the float sample at 110 and 120 where Prometheus returns nothing (the histogram is newer), `absent(h)` returns 1
-- where Prometheus returns nothing, and `timestamp(h)` returns nothing where Prometheus returns the timestamp of the histogram.
SELECT '-- a function over the selector evaluates the float samples only';
SELECT * FROM prometheusQuery(ts, 'abs(h)', 125);
SELECT * FROM prometheusQueryRange(ts, 'abs(mixed)', 100, 130, 10);
SELECT * FROM prometheusQuery(ts, 'absent(h)', 125);
SELECT * FROM prometheusQuery(ts, 'timestamp(h)', 125);

DROP TABLE ts;
