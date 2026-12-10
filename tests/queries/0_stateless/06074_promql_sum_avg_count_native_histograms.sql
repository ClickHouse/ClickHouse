-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4.

-- The aggregation operators over native histogram samples, as in Prometheus 3.16.0: `sum` and `avg` aggregate the histograms of a group
-- with each other and its floats with each other, a group with both kinds at a step getting nothing there; `count` and `group` count the
-- series with a sample of either kind. The selectors below `sum` and `avg` read the histograms when the aggregation is the result of the
-- query or is given to a consumer handling histograms (see selectorRequestsHistograms in fromSelector.cpp).

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- h: integer histograms of two series at 100 and 110, without a reset.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'h', map('job', 'a'),
    CAST([(toDateTime64(100, 3), 1.5, 3, [(0, 1), (1, 2)]), (toDateTime64(110, 3), 3., 6, [(0, 2), (1, 4)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))')
UNION ALL
SELECT 'h', map('job', 'b'),
    CAST([(toDateTime64(100, 3), 2.5, 5, [(0, 2), (1, 3)]), (toDateTime64(110, 3), 3.5, 7, [(0, 3), (1, 4)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
-- m: a series of floats and a series of histograms of one metric.
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(100, 3), 1.)]);
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'm', map('job', 'b'),
    CAST([(toDateTime64(100, 3), 1., 2, [(0, 2)])],
         'Array(Tuple(timestamp DateTime64(3), sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64))))');
-- c: a histogram with custom buckets and one with exponential buckets.
INSERT INTO ts (metric_name, tags, histograms)
SELECT 'c', map('job', 'a'),
    CAST([(toDateTime64(100, 3), -53, 1., 2, [(0, 1), (1, 1)], [1.])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))')
UNION ALL
SELECT 'c', map('job', 'b'),
    CAST([(toDateTime64(100, 3), 0, 1., 2, [(0, 2)], [])],
         'Array(Tuple(timestamp DateTime64(3), schema Int8, sum Float64, count_int Int64, positive_int Array(Tuple(Int32, Int64)),
                      custom_values Array(Float64)))');
-- f: floats.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('f', map('job', 'a'), [(toDateTime64(100, 3), 1.)]),
    ('f', map('job', 'b'), [(toDateTime64(100, 3), 2.)]);

SELECT '-- sum and avg: a float histogram, the metric name dropped';
SELECT * FROM prometheusQuery(ts, 'sum(h)', 100);
SELECT * FROM prometheusQuery(ts, 'avg(h)', 100);

SELECT '-- the hints of the samples at 110, no reset, stay';
SELECT * FROM prometheusQuery(ts, 'sum by (job) (h)', 110) ORDER BY tags;
SELECT * FROM prometheusQuery(ts, 'sum(h)', 110);

SELECT '-- count and group count the histograms with the floats';
SELECT * FROM prometheusQuery(ts, 'count(h)', 100);
SELECT * FROM prometheusQuery(ts, 'count(m)', 100);
SELECT * FROM prometheusQuery(ts, 'group(m)', 100);

SELECT '-- a group with floats and histograms, or with custom and exponential buckets, gives nothing; a group of one kind gives its kind';
SELECT * FROM prometheusQuery(ts, 'sum(m)', 100);
SELECT * FROM prometheusQuery(ts, 'avg(m)', 100);
SELECT * FROM prometheusQuery(ts, 'sum(c)', 100);
SELECT * FROM prometheusQuery(ts, 'sum by (job) (m)', 100) ORDER BY tags;

SELECT '-- floats as over a table without histograms';
SELECT * FROM prometheusQuery(ts, 'sum(f)', 100);
SELECT * FROM prometheusQuery(ts, 'avg(f)', 100);

SELECT '-- the consumers handling histograms take the result';
SELECT * FROM prometheusQuery(ts, 'histogram_count(sum(h))', 100);
SELECT * FROM prometheusQuery(ts, 'histogram_sum(avg(h))', 100);
SELECT * FROM prometheusQuery(ts, 'sum(sum by (job) (h))', 100);
SELECT * FROM prometheusQuery(ts, 'count(sum by (job) (h))', 100);

SELECT '-- the sum of rates: (count, sum, positive buckets) rounded';
SELECT tags, value, (round(histogram.count_float, 6), round(histogram.sum, 6), arrayMap(b -> (b.index, round(b.count, 6)), histogram.positive_float))
FROM prometheusQuery(ts, 'sum(rate(h[11s]))', 110);

SELECT '-- offset and a range query';
SELECT * FROM prometheusQuery(ts, 'sum(h offset 10s)', 110);
SELECT * FROM prometheusQueryRange(ts, 'sum(h)', 100, 110, 10);

SELECT '-- a fused pair of aggregations counting the histograms';
SELECT * FROM prometheusQuery(ts, 'count(m) - count(m)', 100);
SELECT * FROM prometheusQuery(ts, 'count(h) / count(h)', 100);

-- Without `by` an argument without rows still gives one group. It has no floats and no counts, and the pair gives nothing.
SELECT '-- a fused pair over an argument without samples';
SELECT * FROM prometheusQuery(ts, 'sum(m) / count(m)', 1000);
SELECT * FROM prometheusQuery(ts, 'group(m) - max(m)', 1000);
SELECT * FROM prometheusQuery(ts, 'count(m) - group(m)', 1000);
SELECT * FROM prometheusQueryRange(ts, 'max(m) / count(m)', 1000, 1100, 100);

-- Intended until binary operators handle histograms (see the native histograms section of
-- docs/concepts/features/connect-to-clickhouse/prometheus/index.mdx): `sum` below them evaluates the float samples only, and `h` has none.
SELECT '-- an operator above sum evaluating floats only';
SELECT * FROM prometheusQuery(ts, 'sum(h) * 2', 100);
SELECT * FROM prometheusQuery(ts, 'sum(h) / count(h)', 100);

DROP TABLE ts;
