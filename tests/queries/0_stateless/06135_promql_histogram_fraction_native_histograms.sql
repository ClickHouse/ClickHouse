-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- `histogram_fraction` over native histogram samples: the fraction of the observations of every native histogram of the argument between
-- two bounds as Prometheus 3.16.0 computes it, next to the fractions of the classic histograms (float samples with an `le` tag). The
-- argument reads the histograms when it is a selector, a range function with the histogram form over a range selector, or `sum` or `avg`
-- of them (see selectorRequestsHistograms in fromSelector.cpp). A classic and a native histogram with the same tags at one step give
-- nothing for that step. The fractions are printed as `Float32`: `log2` can differ in the last bit from Prometheus's and between
-- platforms.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- nh: a histogram at 100 per `case`: positive buckets in an integer histogram and negative buckets in a float histogram, each with a zero
-- bucket, and custom buckets. 06134_timeseries_histogram_fraction_function covers the other cases of the fraction.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'nh', map('case', 'positive'),
    CAST([(toDateTime64(100, 3), 0, 0.001, 100., 12, 2, [(0, 2), (1, 3), (2, 0), (3, 1), (4, 4)], [])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64,
                      positive_int Array(Tuple(Int32, Int64)), negative_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'nh', map('case', 'negative'),
    CAST([(toDateTime64(100, 3), true, 0, 0.001, 100., 12., 2., [(0, 2.), (1, 3.), (2, 0.), (3, 1.), (4, 4.)])],
         'Array(Tuple(timestamp DateTime64(3), is_float Bool, schema Int8, zero_threshold Float64, sum Float64, count_float Float64,
                      zero_count_float Float64, negative_float Array(Tuple(Int32, Float64))))');
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'nh', map('case', 'custom'),
    CAST([(toDateTime64(100, 3), -53, 5., 4, [(0, 1), (1, 2), (2, 1)], [5., 10.])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))');

-- testhistogram: two histograms as classic buckets and as the native histograms with custom buckets they convert to.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('testhistogram_bucket', map('start', 'positive', 'le', '0.1'), [(toDateTime64(100, 3), 50.)]),
    ('testhistogram_bucket', map('start', 'positive', 'le', '.2'), [(toDateTime64(100, 3), 70.)]),
    ('testhistogram_bucket', map('start', 'positive', 'le', '1e0'), [(toDateTime64(100, 3), 110.)]),
    ('testhistogram_bucket', map('start', 'positive', 'le', '+Inf'), [(toDateTime64(100, 3), 120.)]),
    ('testhistogram_bucket', map('start', 'negative', 'le', '-.2'), [(toDateTime64(100, 3), 10.)]),
    ('testhistogram_bucket', map('start', 'negative', 'le', '-0.1'), [(toDateTime64(100, 3), 20.)]),
    ('testhistogram_bucket', map('start', 'negative', 'le', '0.3'), [(toDateTime64(100, 3), 20.)]),
    ('testhistogram_bucket', map('start', 'negative', 'le', '+Inf'), [(toDateTime64(100, 3), 30.)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'testhistogram', map('start', 'positive'),
    CAST([(toDateTime64(100, 3), -53, 0., 120, [(0, 50), (1, 20), (2, 40), (3, 10)], [0.1, 0.2, 1.])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))')
UNION ALL
SELECT 'testhistogram', map('start', 'negative'),
    CAST([(toDateTime64(100, 3), -53, 0., 30, [(0, 10), (1, 10), (2, 0), (3, 10)], [-0.2, -0.1, 0.3])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))');

-- series: a classic and a native histogram with the same tags (the native count matches its buckets).
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('series', map('host', 'a', 'le', '0.1'), [(toDateTime64(100, 3), 2.)]),
    ('series', map('host', 'a', 'le', '1'), [(toDateTime64(100, 3), 3.)]),
    ('series', map('host', 'a', 'le', '+Inf'), [(toDateTime64(100, 3), 9.)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'series', map('host', 'a'),
    CAST([(toDateTime64(100, 3), 5., 12, [(0, 9), (1, 2), (2, 1)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

-- plain: float samples without an `le` tag, and with an `le` tag that isn't a number.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('plain', map('job', 'a'), [(toDateTime64(100, 3), 1.)]),
    ('plain', map('job', 'b', 'le', 'none'), [(toDateTime64(100, 3), 2.)]);

-- mix: classic buckets at 100 and a native histogram at 300, both seen at 300 (the lookback is 5 minutes).
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('mix', map('le', '1'), [(toDateTime64(100, 3), 1.)]),
    ('mix', map('le', '+Inf'), [(toDateTime64(100, 3), 2.)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'mix', map(), CAST([(toDateTime64(300, 3), 4., 4, [(0, 1), (1, 2), (2, 1)])],
    'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

-- w: a series with an `le` tag and both kinds, a float sample at 100 and a native histogram at 110, which supersedes the float sample
-- there; and the bucket `le="+Inf"` of its classic histogram at 100.
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'w', map('job', 'w', 'le', '0.5'), [(toDateTime64(100, 3), 3.)],
    CAST([(toDateTime64(110, 3), 1., 3, [(0, 3)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, samples) VALUES ('w', map('job', 'w', 'le', '+Inf'), [(toDateTime64(100, 3), 6.)]);

-- nle: a native histogram with an `le` tag, and a classic bucket of the group without `le`.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'nle', map('le', '0.5'), CAST([(toDateTime64(100, 3), 4., 4, [(0, 1), (1, 2), (2, 1)])],
    'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
INSERT INTO ts (metric_name, tags, samples) VALUES ('nle', map('le', '+Inf'), [(toDateTime64(100, 3), 5.)]);

-- c: integer histograms of a counter at 120, 130 and 140 (as in 05819_promql_rate_native_histograms).
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'c', map('job', 'api'),
    CAST([(toDateTime64(120, 3), 20., 10, [(0, 4), (1, 6)]),
          (toDateTime64(130, 3), 30., 15, [(0, 6), (1, 9)]),
          (toDateTime64(140, 3), 40., 20, [(0, 8), (1, 12)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

-- stale: a histogram at 100 and the stale marker (the NaN with the payload 0x7FF0000000000002 in `sum`) at 110; dup_a and dup_b: the same
-- tags without the metric name.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'stale', map(),
    CAST([(toDateTime64(100, 3), 4., 4, [(0, 1), (1, 2), (2, 1)]), (toDateTime64(110, 3), reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, [])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))')
UNION ALL
SELECT 'dup_a', map('job', 'x'), CAST([(toDateTime64(100, 3), 4., 4, [(0, 1), (1, 2), (2, 1)])],
    'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))')
UNION ALL
SELECT 'dup_b', map('job', 'x'), CAST([(toDateTime64(100, 3), 4., 4, [(0, 1), (1, 2), (2, 1)])],
    'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');

SELECT '-- the fractions of native histograms, the metric name dropped';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-2, 2, nh)', 100);

SELECT '-- an infinite bound: the fraction of the observations below or above a value';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-Inf, 1, nh{case="positive"})', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(1, +Inf, nh{case="positive"})', 100);

SELECT '-- 0 if the lower bound is not less than the upper one, NaN for a NaN bound';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(2, 1, nh{case="positive"})', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(NaN, 1, nh{case="positive"})', 100);

SELECT '-- custom buckets are split as the classic histogram they come from, up to rounding';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 0.2, testhistogram)', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 0.2, testhistogram_bucket)', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-0.15, 0.5, testhistogram)', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-0.15, 0.5, testhistogram_bucket)', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0.5, +Inf, testhistogram)', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0.5, +Inf, testhistogram_bucket)', 100);

SELECT '-- the classic histograms of an expression without native histograms';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 0.2, abs(testhistogram_bucket))', 100);

SELECT '-- a classic and a native histogram with the same tags: each alone has a fraction, together nothing';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 1, series{le=~".+"})', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 1, series{le=""})', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 1, series)', 100);

SELECT '-- only the steps with both kinds give nothing: the classic fraction at 100 and 200, nothing at 300, the native one at 400';
SELECT tags, arrayMap(s -> (s.1, toFloat32(s.2)), samples) FROM prometheusQueryRange(ts, 'histogram_fraction(0, 1, mix)', 100, 400, 100);

SELECT '-- a series with an `le` tag and both kinds is a bucket of the classic histogram at 100 and a native histogram at 110';
SELECT tags, arrayMap(s -> (s.1, toFloat32(s.2)), samples) FROM prometheusQueryRange(ts, 'histogram_fraction(0, 0.75, w)', 100, 110, 10);

SELECT '-- a native histogram with an `le` tag keeps it and is not a bucket of the classic histogram without `le`';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 2, nle)', 100);

SELECT '-- float samples without an `le` tag that is a number are skipped';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 1, plain)', 100);

SELECT '-- over the histograms computed by rate and increase';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 1, rate(c[30s]))', 140);
SELECT tags, arrayMap(s -> (s.1, toFloat32(s.2)), samples) FROM prometheusQueryRange(ts, 'histogram_fraction(0, 1, increase(c[30s]))', 120, 160, 10);

SELECT '-- offset and @ modifiers';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-2, 2, nh{case="positive"} offset 10s)', 110);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(-2, 2, nh{case="positive"} @ 100)', 1000);

SELECT '-- a stale marker is absence';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 2, stale)', 105);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 2, stale)', 115);

SELECT '-- series with the same tags without the metric name';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 2, {__name__=~"dup_a|dup_b"})', 100); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- `sum` gives `histogram_fraction` the sum of the native histograms of its argument, here of one histogram.
SELECT '-- under an aggregation: the fraction of the sum of the native histograms, and of the classic buckets summed by le';
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 0.2, sum(testhistogram{start="positive"}))', 100);
SELECT tags, toFloat32(value) FROM prometheusQuery(ts, 'histogram_fraction(0, 0.2, sum by (le) (testhistogram_bucket{start="positive"}))', 100);

SELECT '-- the bounds must be constant, which `time()` is not in a range query';
SELECT * FROM prometheusQueryRange(ts, 'histogram_fraction(0, time(), nh)', 100, 200, 100); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM prometheusQueryRange(ts, 'histogram_fraction(time(), 1, nh)', 100, 200, 100); -- { serverError NOT_IMPLEMENTED }

DROP TABLE ts;
