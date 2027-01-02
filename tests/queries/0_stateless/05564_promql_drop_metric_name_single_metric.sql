-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Functions and operators drop the metric name `__name__`. If their vector argument selects one metric name
-- (`m`, `{__name__="m"}`, with offset or @ or as a subquery), its series can't get the same tags without the name,
-- so the converter skips the GROUP BY with the duplicate series check. The results must stay the same,
-- and selectors over several metric names must still merge or reject the series which get the same tags.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 2.0), (toDateTime64(120, 3), 4.0), (toDateTime64(130, 3), 8.0)]),
    ('m', map('host', 'h2'), [(toDateTime64(100, 3), -10.0), (toDateTime64(110, 3), 20.0), (toDateTime64(120, 3), 40.0), (toDateTime64(130, 3), 80.0)]),
    ('n', map('host', 'h1'), [(toDateTime64(100, 3), 5.0), (toDateTime64(110, 3), 15.0), (toDateTime64(120, 3), 25.0), (toDateTime64(130, 3), 35.0)]),
    ('old', map('host', 'h3'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 2.0)]),
    ('new', map('host', 'h3'), [(toDateTime64(120, 3), 3.0), (toDateTime64(130, 3), 4.0)]),
    ('p', map('host', 'h4'), [(toDateTime64(100, 3), 1.0)]),
    ('q', map('host', 'h4'), [(toDateTime64(110, 3), 2.0)]),
    ('r', map('host', 'h4'), [(toDateTime64(120, 3), 3.0), (toDateTime64(130, 3), 4.0)]),
    ('s', map('host', 'h4'), [(toDateTime64(130, 3), 5.0)]),
    ('b_bucket', map('le', '1'), [(toDateTime64(100, 3), 1.0), (toDateTime64(130, 3), 2.0)]),
    ('b_bucket', map('le', '+Inf'), [(toDateTime64(100, 3), 4.0), (toDateTime64(130, 3), 4.0)]),
    ('g', map('host', 'h5'), [(toDateTime64(100, 3), 10.0), (toDateTime64(110, 3), 10.0), (toDateTime64(120, 3), 10.0), (toDateTime64(130, 3), 10.0)]),
    ('g1', map('host', 'h5'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 2.0)]),
    ('g2', map('host', 'h5'), [(toDateTime64(120, 3), 3.0), (toDateTime64(130, 3), 4.0)]);

SELECT '-- one metric name: one aggregation step less than the same selector written as a regular expression';
SELECT
    (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'rate(m[20s])', start_time = 100, end_time = 130, step = 10)))
    - (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'rate({__name__=~"m|no_such_metric"}[20s])', start_time = 100, end_time = 130, step = 10)));
SELECT
    (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'abs(m)', time = 130)))
    - (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'abs({__name__=~"m|no_such_metric"})', time = 130)));
SELECT
    (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'abs(sum by (__name__, host) (m and n))', time = 130)))
    - (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'abs(sum by (__name__, host) ({__name__=~"m|no_such_metric"} and n))', time = 130)));
SELECT
    (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, b_bucket)', time = 130)))
    - (SELECT countIf(explain LIKE '%Aggregating%') FROM (EXPLAIN SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, {__name__=~"b_bucket|no_such_metric"})', time = 130)));

SELECT '-- one metric name: results and propagation';
SELECT * FROM prometheusQuery(ts, 'rate(m[20s]) * 2', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'rate({__name__="m"}[20s] @ 130 offset 10s)', time = 100) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'max_over_time(m[20s:10s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, '-m * 2', time = 100) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'timestamp(m > 0)', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'histogram_quantile(0.5, b_bucket)', time = 130) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'abs(m unless n)', time = 100) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'sum by (__name__, host) (m and n) + on(__name__, host) m', time = 100) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'abs(label_replace(topk(2, m), "env", "prod", "host", "(.*)"))', time = 100) ORDER BY ALL;

SELECT '-- several metric names: merge across steps';
SELECT * FROM prometheusQuery(ts, 'max_over_time({host="h3"}[5s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'max_over_time({__name__=~"p|q|r"}[5s])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'abs(last_over_time(old[5s]) or last_over_time(new[5s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'abs(g > on(host) group_left(__name__) last_over_time({__name__=~"g1|g2"}[5s]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- several metric names and resets: reject duplicates at the same step';
SELECT * FROM prometheusQuery(ts, 'rate({host="h1"}[20s])', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs({__name__=~"m|n", host="h1"})', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'max_over_time({__name__=~"p|q|r|s"}[5s])', start_time = 100, end_time = 130, step = 10); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs(m or on(__name__, host) n)', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs(label_replace(label_replace(m, "__name__", "$1", "host", "(.*)"), "host", "", "host", ".*"))', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs(label_replace(label_join(m, "__name__", "-", "host"), "host", "", "host", ".*"))', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs(sum by (__name__) ({host="h1"}))', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'abs(count_values("__name__", m))', time = 130); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT '-- scalar conversions and aggregations dropping metric name';
SELECT * FROM prometheusQuery(ts, 'abs(vector(scalar(m{host="h1"})))', time = 130) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'sum by (host) (m)', time = 130) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts, 'count_values("val", m)', time = 130) ORDER BY ALL;

DROP TABLE ts;
