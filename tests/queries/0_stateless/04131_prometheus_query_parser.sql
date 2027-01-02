-- Tags: no-fasttest, no-msan
-- ^^ ANTLR4 support is disabled in the fast-test build, and the PromQL
-- grammar requires it.
--
-- Exercise Prometheus/PromQL parsing (Parsers/Prometheus/PrometheusQueryParsingUtil.cpp
-- and the ANTLR visitor) via the prometheusQuery() / prometheusQueryRange() table
-- functions against an empty TimeSeries table. This drives tryParseScalar,
-- tryUnescapeStringLiteral and the ANTLR grammar end-to-end.
--
-- Scope note: scalar / arithmetic / unary / bool-comparison / vector / scalar
-- expressions return concrete values that genuinely exercise the evaluator.
-- The selector-based queries (rate, offset, label matchers, by/without,
-- group_left/right, prometheusQueryRange) only assert count() == 0 because the
-- TimeSeries engine does not support direct INSERT (data only enters via the
-- Prometheus remote-write HTTP path). They still cover the *parser* surface,
-- which is the goal here; an evaluator regression on an empty selector would
-- need a separate integration test.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

SELECT '--- scalar expressions ---';
SELECT value FROM prometheusQuery('ts', '1 + 2', time = 1000);
SELECT value FROM prometheusQuery('ts', '10 * 5', time = 1000);
SELECT value FROM prometheusQuery('ts', '10 - 3', time = 1000);
SELECT value FROM prometheusQuery('ts', '10 / 4', time = 1000);
SELECT value FROM prometheusQuery('ts', '2 ^ 5', time = 1000);
SELECT value FROM prometheusQuery('ts', '10 % 3', time = 1000);

SELECT '--- unary operators ---';
SELECT value FROM prometheusQuery('ts', '-5', time = 1000);
SELECT value FROM prometheusQuery('ts', '+3.14', time = 1000);

SELECT '--- bool comparison with bool modifier ---';
SELECT value FROM prometheusQuery('ts', '1 > bool 2', time = 1000);
SELECT value FROM prometheusQuery('ts', '2 >= bool 2', time = 1000);
SELECT value FROM prometheusQuery('ts', '1 == bool 1', time = 1000);
SELECT value FROM prometheusQuery('ts', '1 != bool 2', time = 1000);
SELECT value FROM prometheusQuery('ts', '3 < bool 4', time = 1000);
SELECT value FROM prometheusQuery('ts', '3 <= bool 3', time = 1000);

SELECT '--- tryParseScalar: scientific / hex / infinity / NaN ---';
SELECT value FROM prometheusQuery('ts', '1.5e3', time = 1000);
SELECT value FROM prometheusQuery('ts', '0x1F', time = 1000);
SELECT value FROM prometheusQuery('ts', 'Inf', time = 1000);
SELECT value FROM prometheusQuery('ts', '+Inf', time = 1000);
SELECT value FROM prometheusQuery('ts', '-Inf', time = 1000);
SELECT value FROM prometheusQuery('ts', 'NaN', time = 1000);

SELECT '--- vector() and scalar() ---';
SELECT value FROM prometheusQuery('ts', 'vector(42)', time = 1000);
SELECT value FROM prometheusQuery('ts', 'scalar(vector(7))', time = 1000);

SELECT '--- duration variants: ms, s, m, h, d, w, y ---';
SELECT count() FROM prometheusQuery('ts', 'rate(up[500ms])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[30s])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[5m])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[1h])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[2d])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[1w])', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'rate(up[1y])', time = 1000);

SELECT '--- compound durations (1h30m / 1y6mo-like) ---';
SELECT count() FROM prometheusQuery('ts', 'rate(up[1h30m])', time = 1000);

SELECT '--- offsets, positive and negative ---';
SELECT count() FROM prometheusQuery('ts', 'up offset 5m', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up offset -5m', time = 1000);

SELECT '--- label matchers (=, !=, =~, !~) ---';
SELECT count() FROM prometheusQuery('ts', 'up{job="myjob"}', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up{job!="myjob"}', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up{job=~".*"}', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up{job!~"ignore"}', time = 1000);

SELECT '--- aggregations with by / without ---';
SELECT count() FROM prometheusQuery('ts', 'sum by (job) (up)', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'sum without (instance) (up)', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'sum by ("service.name", "k8s.namespace.name") (up)', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'max without ("deployment.environment") (up)', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'topk(3, up)', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'quantile(0.5, up)', time = 1000);

SELECT '--- binary ops with group / ignoring / on ---';
SELECT count() FROM prometheusQuery('ts', 'up * on (job) up', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up * ignoring (instance) up', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up * on (job) group_left() up', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up * ignoring (instance) group_right() up', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up * on ("service.name") group_left ("pod.name") target_info', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up / ignoring ("cluster.name") group_right ("instance.name") target_info', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up + 1', time = 1000);
SELECT count() FROM prometheusQuery('ts', 'up + on () 1', time = 1000);

SELECT '--- prometheusQueryRange with various steps ---';
SELECT count() FROM prometheusQuery('ts', 'up', start_time = 1000, end_time = 2000, step = 60);
SELECT count() FROM prometheusQuery('ts', 'up', start_time = 1000, end_time = 2000, step = 1);

SELECT '--- error: invalid syntax ---';
SELECT * FROM prometheusQuery('ts', 'not valid!!!', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'rate(up[])', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'rate(up[abc])', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', '1 +', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'up{job=}', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'up{job="unclosed}', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'sum by ("") (up)', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'up + on (job) 1', time = 1000); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'up == ignoring (instance) 1', time = 1000); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

DROP TABLE ts;
