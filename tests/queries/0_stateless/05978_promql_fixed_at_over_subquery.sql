-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A range function over a subquery with a fixed `@` modifier, in instant and range queries: its result at the fixed time is
-- repeated over the grid of the query. The expected values are the results of Prometheus 3.16.0.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- At 250 the subquery `test[5m:1m]` has the points 120, 180 and 240 with the values 1, 4 and 13.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('test', map(), arrayMap(x -> (toDateTime64(x.1, 3), x.2),
        [(110, 1.), (120, 1.), (130, 3.), (140, 4.), (190, 5.), (200, 5.), (210, 8.), (220, 12.), (230, 13.)]));

SELECT 'instant queries';
SELECT 'rate', tags, round(value, 9) FROM prometheusQuery(ts, 'rate(test[5m:1m] @ 250)', 250);
SELECT 'quantile_over_time', tags, value FROM prometheusQuery(ts, 'quantile_over_time(0.5, test[5m:1m] @ 250)', 250);
SELECT 'predict_linear', tags, round(value, 9) FROM prometheusQuery(ts, 'predict_linear(test[5m:1m] @ 250, 60)', 250);
SELECT 'last_over_time', tags, value FROM prometheusQuery(ts, 'last_over_time(test[5m:1m] @ 250)', 250);

SELECT 'instant query, a fixed window with one point of the subquery: no result';
SELECT tags, value FROM prometheusQuery(ts, 'rate(test[5m:1m] @ 120)', 120);

SELECT 'range query: the same result at every step';
SELECT tags, arrayMap(x -> (toUnixTimestamp64Second(x.1), round(x.2, 9)), samples)
FROM prometheusQueryRange(ts, 'rate(test[5m:1m] @ 250)', 130, 250, 60);

DROP TABLE ts;
