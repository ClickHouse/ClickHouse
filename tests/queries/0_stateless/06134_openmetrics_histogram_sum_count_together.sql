-- A histogram metric point has `_count` if and only if it has `_sum`, and a gaugehistogram
-- point has `_gcount` if and only if it has `_gsum`, for every label set and timestamp.

-- `_sum` without `_count`, and `_count` without `_sum`.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '+Inf') AS tags, 3. AS value
    UNION ALL SELECT 2, 'h_sum', map(), 2.5
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '+Inf') AS tags, 3. AS value
    UNION ALL SELECT 2, 'h_count', map(), 3.
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- The same for a gaugehistogram.
SELECT metric_name, 'g' AS metric_family, 'gaugehistogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'g_bucket' AS metric_name, map('le', '+Inf') AS tags, 3. AS value
    UNION ALL SELECT 2, 'g_gsum', map(), -2.5
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }
SELECT metric_name, 'g' AS metric_family, 'gaugehistogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'g_bucket' AS metric_name, map('le', '+Inf') AS tags, 3. AS value
    UNION ALL SELECT 2, 'g_gcount', map(), 3.
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- The pair is checked per label set: a complete label set does not cover an incomplete one.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '+Inf', 'job', 'a') AS tags, 3. AS value
    UNION ALL SELECT 2, 'h_count', map('job', 'a'), 3.
    UNION ALL SELECT 3, 'h_sum', map('job', 'a'), 2.5
    UNION ALL SELECT 4, 'h_bucket', map('le', '+Inf', 'job', 'b'), 1.
    UNION ALL SELECT 5, 'h_count', map('job', 'b'), 1.
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- And per timestamp.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '+Inf') AS tags, [(toDateTime64(1, 3), 3.), (toDateTime64(2, 3), 4.)] AS samples
    UNION ALL SELECT 2, 'h_count', map(), [(toDateTime64(1, 3), 3.), (toDateTime64(2, 3), 4.)]
    UNION ALL SELECT 3, 'h_sum', map(), [(toDateTime64(1, 3), 2.5)]
) ORDER BY n FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- Points with both or neither of them are valid.
SELECT metric_name, 'h' AS metric_family, 'histogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'h_bucket' AS metric_name, map('le', '+Inf', 'job', 'a') AS tags, 3. AS value
    UNION ALL SELECT 2, 'h_count', map('job', 'a'), 3.
    UNION ALL SELECT 3, 'h_sum', map('job', 'a'), 2.5
    UNION ALL SELECT 4, 'h_bucket', map('le', '+Inf', 'job', 'b'), 1.
) ORDER BY n FORMAT OpenMetrics;
SELECT metric_name, 'g' AS metric_family, 'gaugehistogram' AS type, tags, [(toDateTime64(1, 3), value)] AS samples FROM
(
    SELECT 1 AS n, 'g_bucket' AS metric_name, map('le', '+Inf') AS tags, 3. AS value
    UNION ALL SELECT 2, 'g_gsum', map(), -2.5
    UNION ALL SELECT 3, 'g_gcount', map(), 3.
) ORDER BY n FORMAT OpenMetrics;
