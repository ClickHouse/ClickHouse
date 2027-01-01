-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- At an exact rank quantileExactInclusive and quantileExactExclusive return the element at that rank,
-- even if the next element (or the delta to it) is infinite.

SELECT quantileExactInclusive(0.5)(x) FROM values('x Float64', 1, 2, inf);
SELECT quantileExactInclusive(0.5)(x) FROM values('x Float32', 1, 2, inf);
SELECT quantileExactInclusive(0.5)(x) FROM values('x Float64', 1, inf, inf);
SELECT quantileExactInclusive(0.5)(x) FROM values('x Float64', -inf, -inf, 3);
SELECT quantileExactInclusive(0)(x) FROM values('x Float64', -1.7e308, 1.7e308);
SELECT quantilesExactInclusive(0, 0.5, 1)(x) FROM values('x Float64', -1.7e308, 1.7e308);
SELECT quantilesExactInclusive(0.5, 0.25, 0.75)(x) FROM values('x Float64', 1, 2, inf);
SELECT quantileExactInclusive(0.49999999999999994)(x) FROM values('x Float64', -inf, inf, inf);
SELECT quantilesExactInclusive(0.49999999999999994)(x) FROM values('x Float64', -inf, inf, inf);
SELECT quantileExactInclusive(0.49999999999999994)(x) < 0 FROM values('x Float64', -1, 0, 1);
SELECT quantileExactExclusive(0.5)(x) FROM values('x Float64', 1, 2, inf);
SELECT quantilesExactExclusive(0.25, 0.5)(x) FROM values('x Float64', -inf, -inf, 3);

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('v', {'test':'finite before +Inf','point':'a'}, [(fromUnixTimestamp64Milli(0), 1)]),
    ('v', {'test':'finite before +Inf','point':'b'}, [(fromUnixTimestamp64Milli(0), 2)]),
    ('v', {'test':'finite before +Inf','point':'c'}, [(fromUnixTimestamp64Milli(0), inf)]),
    ('v', {'test':'+Inf at the rank','point':'a'}, [(fromUnixTimestamp64Milli(0), 1)]),
    ('v', {'test':'+Inf at the rank','point':'b'}, [(fromUnixTimestamp64Milli(0), inf)]),
    ('v', {'test':'+Inf at the rank','point':'c'}, [(fromUnixTimestamp64Milli(0), inf)]),
    ('v', {'test':'-Inf at the rank','point':'a'}, [(fromUnixTimestamp64Milli(0), -inf)]),
    ('v', {'test':'-Inf at the rank','point':'b'}, [(fromUnixTimestamp64Milli(0), -inf)]),
    ('v', {'test':'-Inf at the rank','point':'c'}, [(fromUnixTimestamp64Milli(0), 3)]);

SELECT tags, value FROM prometheusQuery(ts, 'quantile without (point) (0.5, v)', time = 60) ORDER BY toString(tags);
SELECT tags, value FROM prometheusQuery(ts, 'quantile without (point) (scalar(vector(0.5)), v)', time = 60) ORDER BY toString(tags);

DROP TABLE ts;
