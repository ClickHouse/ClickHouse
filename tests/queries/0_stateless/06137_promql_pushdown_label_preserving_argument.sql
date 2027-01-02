-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `promql_push_down_label_matchers` copies the label matchers of one side of a PromQL binary operator into the
-- selectors of the other side. The matchers reach a selector through the argument whose series become the result
-- of each node with the same labels. The documentation of the setting (`src/Core/Settings.cpp`, published as
-- docs/reference/settings/session-settings/promql.mdx) states the rule: a matcher goes "through a function over a
-- range or an operator with a scalar unless its input is one metric selected by name", while "other functions and
-- the unary minus stop the matchers".
-- 05271_promql_label_matcher_pushdown covers the operators the matchers cross; this test covers the shapes of the
-- label-preserving argument itself: a function over a range whose other argument is a scalar, an operator with a
-- scalar on either side, and two shapes that have no such argument at all.

SET session_timezone = 'UTC';
SET enable_time_series_table = 1;
SET promql_push_down_label_matchers = 1;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_empty;

CREATE TABLE ts ENGINE = TimeSeries;
-- EXPLAIN keeps the selector filters in the plan only for an empty table, as in 05271_promql_label_matcher_pushdown.
CREATE TABLE ts_empty ENGINE = TimeSeries;

-- Two series of two metrics. The evaluation time is 110, so the [1m] window (50, 110] holds both samples of a series.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.0), (toDateTime64(110, 3), 3.0)]),
    ('m', map('host', 'h2'), [(toDateTime64(100, 3), 5.0), (toDateTime64(110, 3), 7.0)]),
    ('n', map('host', 'h1'), [(toDateTime64(100, 3), 2.0), (toDateTime64(110, 3), 4.0)]),
    ('n', map('host', 'h2'), [(toDateTime64(100, 3), 6.0), (toDateTime64(110, 3), 8.0)]);

-- Every query below prints the metric name and the label values each of its instant selectors filters by, so
-- `m h1` means the matcher `host="h1"` of the right side reached the selector of `m` on the left side.
-- A runtime filter on the tags of the series, which `timeSeriesTagsToMap` makes from `metric_name`, isn't a filter of a selector.
-- The pretty format can show the column `tags` as the expression `timeSeriesTagsToMap(tags, ...)` with the same name, so it's turned off.
SELECT '-- a matcher goes through a function over a range, past the scalar argument of the function';

SELECT 'quantile_over_time(0.5, m[1m]) / on(host) n{host="h1"}' AS query,
    arraySort(groupUniqArray(arrayStringConcat(extractAll(explain, '(?:metric_name|String[)]), \'([a-z0-9]+)\'_String'), ' '))) AS selectors
FROM (EXPLAIN pretty = 0 SELECT * FROM prometheusQuery('ts_empty', 'quantile_over_time(0.5, m[1m]) / on(host) n{host="h1"}', time = 110))
WHERE explain LIKE '%Filter column:%metric_name%' AND explain NOT LIKE '%timeSeriesTagsToMap%';

SELECT 'predict_linear(m[1m], 60) / on(host) n{host="h1"}' AS query,
    arraySort(groupUniqArray(arrayStringConcat(extractAll(explain, '(?:metric_name|String[)]), \'([a-z0-9]+)\'_String'), ' '))) AS selectors
FROM (EXPLAIN pretty = 0 SELECT * FROM prometheusQuery('ts_empty', 'predict_linear(m[1m], 60) / on(host) n{host="h1"}', time = 110))
WHERE explain LIKE '%Filter column:%metric_name%' AND explain NOT LIKE '%timeSeriesTagsToMap%';

SELECT '-- a matcher goes through an operator with a scalar, on either side of the operator';

SELECT '(2 * m) / on(host) n{host="h1"}' AS query,
    arraySort(groupUniqArray(arrayStringConcat(extractAll(explain, '(?:metric_name|String[)]), \'([a-z0-9]+)\'_String'), ' '))) AS selectors
FROM (EXPLAIN pretty = 0 SELECT * FROM prometheusQuery('ts_empty', '(2 * m) / on(host) n{host="h1"}', time = 110))
WHERE explain LIKE '%Filter column:%metric_name%' AND explain NOT LIKE '%timeSeriesTagsToMap%';

SELECT '(m * 2) / on(host) n{host="h1"}' AS query,
    arraySort(groupUniqArray(arrayStringConcat(extractAll(explain, '(?:metric_name|String[)]), \'([a-z0-9]+)\'_String'), ' '))) AS selectors
FROM (EXPLAIN pretty = 0 SELECT * FROM prometheusQuery('ts_empty', '(m * 2) / on(host) n{host="h1"}', time = 110))
WHERE explain LIKE '%Filter column:%metric_name%' AND explain NOT LIKE '%timeSeriesTagsToMap%';

-- A matcher of the metric name which is not an equality can select more than one metric, so the operator could make
-- two series the same after it drops the metric name, and the matcher stops before the selector.
SELECT '-- but not when the input of the operator is not one metric selected by name';

SELECT '(2 * {__name__=~"m"}) / on(host) n{host="h1"}' AS query,
    arraySort(groupUniqArray(arrayStringConcat(extractAll(explain, '(?:metric_name|String[)]), \'([a-z0-9]+)\'_String'), ' '))) AS selectors
FROM (EXPLAIN pretty = 0 SELECT * FROM prometheusQuery('ts_empty', '(2 * {__name__=~"m"}) / on(host) n{host="h1"}', time = 110))
WHERE explain LIKE '%Filter column:%metric_name%' AND explain NOT LIKE '%timeSeriesTagsToMap%';

-- The results of the same queries. The pushdown only decides which series are read, so every query returns the
-- series of `h1`: the median of (1, 3) is 2, `predict_linear` extrapolates 3 + 60 * 0.2, and `2 * 3` is 6.
SELECT '-- the results, with the matchers pushed down';
SELECT tags, value FROM prometheusQuery('ts', 'quantile_over_time(0.5, m[1m]) / on(host) n{host="h1"}', time = 110) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery('ts', 'predict_linear(m[1m], 60) / on(host) n{host="h1"}', time = 110) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery('ts', '(2 * m) / on(host) n{host="h1"}', time = 110) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery('ts', '(m * 2) / on(host) n{host="h1"}', time = 110) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery('ts', '(2 * {__name__=~"m"}) / on(host) n{host="h1"}', time = 110) ORDER BY ALL;

-- The pushdown runs before the converter checks the types of the arguments, so it also looks for the
-- label-preserving argument of a node which has none, and these queries must still fail with the type error.
-- Prometheus rejects both too: `rate` needs a range vector, and a subquery needs an instant vector, which a scalar
-- becomes only through `vector()` (as in 05338_promql_range_function_over_scalar_subquery).
SELECT '-- a shape with no label-preserving argument is still rejected by the type check';
SELECT * FROM prometheusQuery('ts', 'rate(m) / on(host) n{host="h1"}', time = 110); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery('ts', 'avg_over_time((2 * 3)[1m:30s]) / on(host) n{host="h1"}', time = 110); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

DROP TABLE ts_empty;
DROP TABLE ts;
