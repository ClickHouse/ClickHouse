-- Tags: no-fasttest
-- PromQL needs ANTLR4, which is disabled in the fast-test build.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- A rounded quotient can hide a nonzero remainder, even for small values.
SELECT value FROM prometheusQuery(ts, '1e18 % 60', 100);
SELECT value FROM prometheusQuery(ts, 'vector(1e18) % 60 == bool 0', 100);
SELECT value FROM prometheusQuery(ts, 'vector(1) % 0.1 > bool 0.05', 100);

-- The quotient overflows, but the remainder is zero.
SELECT value FROM prometheusQuery(ts, 'vector(1e308) % 0.5', 100);

-- The reciprocal distinguishes a negative zero remainder from a positive one.
SELECT value FROM prometheusQuery(ts, '1 / (vector(-4) % 2)', 100);

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('id', 'a'), [(toDateTime64(100, 3), 1e18), (toDateTime64(110, 3), 120), (toDateTime64(120, 3), 100)]),
    ('m', map('id', 'b'), [(toDateTime64(100, 3), 60)]);

-- The two aggregations share the same input, so the converter fuses them.
SELECT samples.2 FROM prometheusQueryRange(ts, 'max(m) % min(m)', 100, 120, 10);

DROP TABLE ts;
