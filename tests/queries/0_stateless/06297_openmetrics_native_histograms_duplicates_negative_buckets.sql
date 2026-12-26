-- FORMAT OpenMetrics: native histogram samples cannot be represented, repeated points of one series and
-- timestamp are written once (or rejected if their values differ), and the histogram rules for negative
-- bucket thresholds are enforced.

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;

-- ===== Native histograms of a `TimeSeries` table =====

DROP TABLE IF EXISTS om_native;
CREATE TABLE om_native ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO om_native (metric_name, tags, histograms)
SELECT 'native', map('job', 'api'),
    CAST([(toDateTime64(100, 3), 5, 2.5, [(0, 3), (1, 2)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
SELECT * FROM om_native ORDER BY metric_family FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- A series with float samples only is exported, and `INSERT ... FORMAT OpenMetrics` fills `histograms` with its default.
DROP TABLE IF EXISTS om_float;
CREATE TABLE om_float ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO om_float FORMAT OpenMetrics
# TYPE g gauge
g{job="api"} 1.5 100
# EOF

SELECT * FROM om_float ORDER BY metric_family FORMAT OpenMetrics;
SELECT metric_name, histograms FROM om_float WHERE metric_name != '';

DROP TABLE om_native;
DROP TABLE om_float;

-- ===== Repeated points of one series =====

-- The same value at the same timestamp in two rows of one series is written once.
SELECT 'g' AS metric_name, [('a', '1')]::Array(Tuple(String, String)) AS tags, samples FROM
(
    SELECT 1 AS n, [(toDateTime64(2, 3), 2.0), (toDateTime64(1, 3), 1.0)] AS samples
    UNION ALL SELECT 2, [(toDateTime64(1, 3), 1.0), (toDateTime64(3, 3), 3.0)]
) ORDER BY n FORMAT OpenMetrics;

-- Different values at the same timestamp cannot be represented.
SELECT 'g' AS metric_name, samples FROM
(
    SELECT 1 AS n, [(toDateTime64(1, 3), 1.0)] AS samples
    UNION ALL SELECT 2, [(toDateTime64(1, 3), 2.0)]
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- Also within a single row.
SELECT 'g' AS metric_name, [(toDateTime64(1, 3), 1.0), (toDateTime64(1, 3), 2.0)] AS samples FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- ===== Negative bucket thresholds =====

-- A histogram with a negative bucket threshold must not have `_sum`.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), v)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '-1') AS tags, 1. AS v
    UNION ALL SELECT 2, 'h_bucket', map('le', '+Inf'), 2.
    UNION ALL SELECT 3, 'h_count', map(), 2.
    UNION ALL SELECT 4, 'h_sum', map(), 1.
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- Without `_sum` and `_count` it is valid.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), v)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '-1') AS tags, 1. AS v
    UNION ALL SELECT 2, 'h_bucket', map('le', '+Inf'), 2.
) ORDER BY n FORMAT OpenMetrics;

-- A gauge histogram may have a negative `_gsum` only with a negative bucket threshold.
SELECT metric_name, 'h' AS metric_family, 'gaugehistogram' AS type, tags, [(toDateTime64(1, 3), v)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '1') AS tags, 1. AS v
    UNION ALL SELECT 2, 'h_bucket', map('le', '+Inf'), 2.
    UNION ALL SELECT 3, 'h_gcount', map(), 2.
    UNION ALL SELECT 4, 'h_gsum', map(), -1.
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

SELECT metric_name, 'h' AS metric_family, 'gaugehistogram' AS type, tags, [(toDateTime64(1, 3), v)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '-1') AS tags, 1. AS v
    UNION ALL SELECT 2, 'h_bucket', map('le', '+Inf'), 2.
    UNION ALL SELECT 3, 'h_gcount', map(), 2.
    UNION ALL SELECT 4, 'h_gsum', map(), -1.
) ORDER BY n FORMAT OpenMetrics;
