-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- `rate`, `increase`, `delta`, `irate`, `idelta` and `last_over_time` over a range selector evaluate its native histogram samples when
-- their result is the result of the query or is given to `histogram_count`, `histogram_sum` or `histogram_avg` (see
-- selectorRequestsHistograms in fromSelector.cpp). The functions drop the metric name; series which get the same tags without it are
-- merged step by step, as for float samples.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- `h`, `h2` and `h3`: integer histograms of a counter, at 120, 130 and 140 (`h2` 80 seconds later); `r`: a counter reset at 140;
-- `m`: float samples; `mixed`: a float sample at 130 between histograms at 120 and 140; `stale_reset` and `stale_grow`: a stale marker
-- at 130 between histograms at 120 and 140, the second one below and above the first one. With the window 30 at 140, (110, 140], the
-- extrapolation factor of the samples at 120, 130 and 140 is 1.5, as of the samples at 120 and 140.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), 30., 15, [(0, 6), (1, 9)]),
          (toDateTime64(140, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h2', map('job', 'api'),
    CAST([(toDateTime64(200, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(210, 3), 30., 15, [(0, 6), (1, 9)]),
          (toDateTime64(220, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h3', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), 30., 15, [(0, 6), (1, 9)]),
          (toDateTime64(140, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'r', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), 30., 15, [(0, 6), (1, 9)]),
          (toDateTime64(140, 3), 10., 5, [(0, 2), (1, 3)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('job', 'api'), [(toDateTime64(120, 3), 10.), (toDateTime64(130, 3), 15.), (toDateTime64(140, 3), 20.)]);
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'mixed', map('job', 'api'), [(toDateTime64(130, 3), 5.)],
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]), (toDateTime64(140, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'stale_reset', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, []),
          (toDateTime64(140, 3), 10., 5, [(0, 2), (1, 3)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'stale_grow', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, []),
          (toDateTime64(140, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

SELECT '-- increase: a float histogram with the gauge hint, the metric name dropped';
SELECT * FROM prometheusQuery(ts, 'increase(h[30s])', 140);

SELECT '-- the histogram before a counter reset is added back';
SELECT * FROM prometheusQuery(ts, 'increase(r[30s])', 140);

-- The marker isn't seen by `increase`: whether the histogram after it is a counter reset is detected against the histogram before it.
SELECT '-- a range selector drops stale markers: the histogram after one is compared with the one before it';
SELECT * FROM prometheusQuery(ts, 'increase(stale_reset[30s])', 140);
SELECT * FROM prometheusQuery(ts, 'increase(stale_grow[30s])', 140);

SELECT '-- rate, irate: (count, sum, positive buckets) rounded';
SELECT tags, value, (round(histogram.count_float, 6), round(histogram.sum, 6), arrayMap(b -> (b.index, round(b.count, 6)), histogram.positive_float))
FROM prometheusQuery(ts, 'rate(h[30s])', 140);
SELECT tags, value, (round(histogram.count_float, 6), round(histogram.sum, 6), arrayMap(b -> (b.index, round(b.count, 6)), histogram.positive_float))
FROM prometheusQuery(ts, 'irate(h[30s])', 140);

SELECT '-- delta and idelta';
SELECT * FROM prometheusQuery(ts, 'delta(h[30s])', 140);
SELECT * FROM prometheusQuery(ts, 'idelta(r[30s])', 140);

SELECT '-- the functions over histograms take the result';
SELECT * FROM prometheusQuery(ts, 'histogram_count(rate(h[30s]))', 140);
SELECT * FROM prometheusQuery(ts, 'histogram_sum(increase(h[30s]))', 140);

SELECT '-- a range query: the windows with fewer than two samples give nothing';
SELECT * FROM prometheusQueryRange(ts, 'increase(h[30s])', 120, 160, 10);

SELECT '-- offset and @ modifiers';
SELECT * FROM prometheusQuery(ts, 'increase(h[30s] offset 10s)', 150);
SELECT * FROM prometheusQueryRange(ts, 'increase(h[30s] @ 140)', 120, 140, 10);

SELECT '-- a window with float and histogram samples gives nothing, a float series keeps its float result';
SELECT * FROM prometheusQuery(ts, 'increase(mixed[30s])', 140);
SELECT * FROM prometheusQuery(ts, 'increase(m[30s])', 140);

SELECT '-- last_over_time over a range selector returns the newest sample as stored, the metric name kept';
SELECT * FROM prometheusQuery(ts, 'last_over_time(h[30s])', 140);

SELECT '-- the series of h and h2 have the same tags without the metric name and results at other steps: they are merged';
SELECT * FROM prometheusQueryRange(ts, 'increase({__name__=~"h2?"}[30s])', 140, 220, 40);

SELECT '-- the series of h and h3 have results at the same step';
SELECT * FROM prometheusQuery(ts, 'increase({__name__=~"h3?"}[30s])', 140); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- Intended until `label_replace` handles histograms (see the native histograms section of
-- docs/concepts/features/connect-to-clickhouse/prometheus/index.mdx): it passes the float samples only, so `rate` under it reads no
-- histograms and `h` contributes nothing.
SELECT '-- a function above rate passing floats only';
SELECT * FROM prometheusQuery(ts, 'label_replace(rate(h[30s]), "x", "y", "job", ".*")', 140);

DROP TABLE ts;
