-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Three or more operands of chained `or` operators with the same matching rules are evaluated together in one query,
-- where each operand is read once, so the size of the generated SQL query grows linearly with the number of the operators.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The steps are 100, 110, 120 and 130, every range selector below is [10], so a sample is visible only at its own step.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('a', map('k', '1'), [(toDateTime64(100, 3), 1)]),
    ('b', map('k', '1'), [(toDateTime64(100, 3), 2), (toDateTime64(110, 3), 2)]),
    ('c', map('k', '1'), [(toDateTime64(100, 3), 3), (toDateTime64(110, 3), 3), (toDateTime64(120, 3), 3), (toDateTime64(130, 3), 3)]),
    ('c', map('k', '2'), [(toDateTime64(100, 3), 4), (toDateTime64(110, 3), 4), (toDateTime64(120, 3), 4), (toDateTime64(130, 3), 4)]),
    ('d', map('k', '1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 6), (toDateTime64(120, 3), 4), (toDateTime64(130, 3), 9)]);

SELECT '-- each operand fills only the steps where the previous operands have no value';
SELECT tags, samples FROM prometheusQuery(ts, 'last_over_time(a[10]) or last_over_time(b[10]) or last_over_time(c[10])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- the nesting of the operators does not matter';
SELECT tags, samples FROM prometheusQuery(ts, 'last_over_time(a[10]) or (last_over_time(b[10]) or last_over_time(c[10]))', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- the same series from several operands is merged into one series, the first operand with a value wins at each step';
SELECT tags, samples FROM prometheusQuery(ts, 'last_over_time(d[10] offset 20) or last_over_time(d[10] offset 10) or last_over_time(d[10])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- the matching rules of a chain are applied to all its operands';
SELECT tags, samples FROM prometheusQuery(ts, 'last_over_time(a[10]) or ignoring(k) last_over_time(b[10]) or ignoring(k) last_over_time(c[10])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- operators with different matching rules are not calculated together';
SELECT tags, samples FROM prometheusQuery(ts, 'last_over_time(a[10]) or on() last_over_time(c[10]) or last_over_time(b[10])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

SELECT '-- a step-invariant part of a chain is calculated separately';
SELECT tags, samples FROM prometheusQuery(ts, '(last_over_time(a[10] @ 100) or last_over_time(b[10] @ 100)) or last_over_time(c[10])', start_time = 100, end_time = 130, step = 10) ORDER BY ALL;

-- Evaluating each operator on the result of the previous one would exceed max_expanded_ast_elements here.
SELECT '-- a chain of 16 operands';
SELECT tags, value FROM prometheusQuery(ts, repeat('c or ', 15) || 'c', time = 130) ORDER BY ALL;

DROP TABLE ts;
