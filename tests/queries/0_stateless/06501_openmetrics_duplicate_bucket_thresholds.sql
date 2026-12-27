-- FORMAT OpenMetrics: the bucket thresholds of a histogram point must be unique, also when they are
-- spelled differently (`1`, `1.0`, `1e0`).

SET session_timezone = 'UTC';

SELECT 'h_bucket' AS metric_name, 'h' AS metric_family, 'histogram' AS type, map('le', x.1) AS tags,
    [(toDateTime64(1, 3), x.2)] AS samples
FROM (SELECT arrayJoin([('1', 1.), ('1.0', 2.), ('+Inf', 3.)]) AS x)
FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

SELECT 'h_bucket' AS metric_name, 'h' AS metric_family, 'gaugehistogram' AS type, map('le', x.1) AS tags,
    [(toDateTime64(1, 3), x.2)] AS samples
FROM (SELECT arrayJoin([('1e0', 1.), ('1', 1.), ('+Inf', 3.)]) AS x)
FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

SELECT 'h_bucket' AS metric_name, 'h' AS metric_family, 'histogram' AS type, map('le', x.1) AS tags,
    [(toDateTime64(1, 3), x.2)] AS samples
FROM (SELECT arrayJoin([('0.5', 1.), ('5e-1', 1.), ('+Inf', 3.)]) AS x)
FORMAT OpenMetrics; -- { clientError BAD_ARGUMENTS }

-- Equal thresholds at different timestamps are not duplicates.
SELECT 'h_bucket' AS metric_name, 'h' AS metric_family, 'histogram' AS type, map('le', x.1) AS tags,
    [(toDateTime64(x.3, 3), x.2)] AS samples
FROM (SELECT arrayJoin([('1', 1., 1), ('+Inf', 3., 1), ('1.0', 2., 2), ('+Inf', 4., 2)]) AS x)
FORMAT OpenMetrics;
