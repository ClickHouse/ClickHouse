-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A range function over one metric name directly under `sum`, `min`, `max`, `avg`, `count`, `stddev`, `stdvar`, `group`
-- or `quantile` leaves `__name__` to that aggregation, which removes it from every group anyway, so the converter emits
-- no separate `timeSeriesRemoveTag(group, '__name__')` pass. The results must equal those of the same selector written
-- as a regular expression, which keeps that pass.
-- The plan shows that pass as `timeSeriesRemoveTag(<group>, '__name__')`. Without grouping (`sum(...)`, `count_values(...)`)
-- the new group is a constant and the planner drops the unused pass anyway, so that case is checked by its results only.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1', 'job', 'a'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 5.0), (toDateTime64(120, 3), 15.0), (toDateTime64(130, 3), 35.0)]),
    ('m', map('host', 'h2', 'job', 'a'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 10.0), (toDateTime64(120, 3), 30.0), (toDateTime64(130, 3), 70.0)]),
    ('m', map('host', 'h3', 'job', 'b'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 20.0), (toDateTime64(120, 3), 40.0), (toDateTime64(130, 3), 60.0)]),
    ('b_bucket', map('le', '1'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 5.0), (toDateTime64(120, 3), 10.0), (toDateTime64(130, 3), 15.0)]),
    ('b_bucket', map('le', '+Inf'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 20.0), (toDateTime64(120, 3), 40.0), (toDateTime64(130, 3), 60.0)]),
    ('x', map('host', 'h1'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 5.0), (toDateTime64(120, 3), 10.0), (toDateTime64(130, 3), 15.0)]),
    ('y', map('host', 'h1'), [(toDateTime64(100, 3), 0.0), (toDateTime64(110, 3), 5.0), (toDateTime64(120, 3), 10.0), (toDateTime64(130, 3), 15.0)]);

SELECT '-- 0: no separate pass removing the metric name';
SELECT 'sum by (job) (rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum without (host) (rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum without (host) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'avg by (job) ((rate(m[20s])))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'avg by (job) ((rate(m[20s])))', start_time = 100, end_time = 130, step = 10));
SELECT 'quantile by (job) (0.5, rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'quantile by (job) (0.5, rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'histogram_quantile(0.5, sum by (le) (rate(b_bucket[20s])))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, sum by (le) (rate(b_bucket[20s])))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (predict_linear(m[20s], 10))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (predict_linear(m[20s], 10))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (quantile_over_time(0.5, m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (quantile_over_time(0.5, m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (integral(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (integral(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (double_exponential_smoothing(m[20s], 0.5, 0.5))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (double_exponential_smoothing(m[20s], 0.5, 0.5))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (rate(m[20s])) / count by (job) (rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s])) / count by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10));

SELECT '-- 1: the pass stays';
SELECT 'rate(m[20s])', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'rate(m[20s])', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (__name__) (rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (__name__) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'topk(1, rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'topk(1, rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'count_values by (job) ("v", rate(m[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'count_values by (job) ("v", rate(m[20s]))', start_time = 100, end_time = 130, step = 10));
SELECT 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s]))', countIf(position(explain, '\'__name__\')') > 0) > 0 FROM (EXPLAIN actions = 1 SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10));

SELECT '-- results, and whether they equal those of the selector written as a regular expression';
SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum(rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum(rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum(rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum without (host) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum without (host) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum without (host) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum by (__name__) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (__name__) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (__name__) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum without (__name__) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum without (__name__) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum without (__name__) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s] @ 130))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s] @ 130))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s] @ 130))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, sum by (le) (rate(b_bucket[20s])))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, sum by (le) (rate(b_bucket[20s])))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, sum by (le) (rate({__name__=~"b_bucket|no_such_metric"}[20s])))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s])) / count by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s])) / count by (job) (rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s])) / count by (job) (rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'quantile by (job) (0.5, rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'quantile by (job) (0.5, rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'quantile by (job) (0.5, rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
SELECT * FROM prometheusQuery(ts, 'count_values("v", rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'count_values("v", rate(m[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'count_values("v", rate({__name__=~"m|no_such_metric"}[20s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));
-- The same range function under an aggregation and bare in one query: the bare occurrence still has no `__name__`.
SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s])) or rate(m[20s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate(m[20s])) or rate(m[20s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL))
     = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQuery(ts, 'sum by (job) (rate({__name__=~"m|no_such_metric"}[20s])) or rate({__name__=~"m|no_such_metric"}[20s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL));

SELECT '-- several metric names: the duplicate series check stays';
SELECT * FROM prometheusQuery(ts, 'sum by (host) (rate({__name__=~"x|y"}[20s]))', start_time = 100, end_time = 130, step = 10); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

DROP TABLE ts;
