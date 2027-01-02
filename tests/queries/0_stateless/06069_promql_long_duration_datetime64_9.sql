-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Durations of 10^9 seconds or more fit into `Int64` for `DateTime64(9)` and must not be rejected.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts (samples Array(Tuple(DateTime64(9), Float64))) ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('counter', map('job', 'test'), [(fromUnixTimestamp64Nano(100000000000), 10.), (fromUnixTimestamp64Nano(120000000000), 20.)]);

SELECT value FROM prometheusQuery(ts, 'increase(counter[4000000000s])', time = 120);
SELECT arrayMap(s -> (toUnixTimestamp64Nano(s.1), s.2), samples) FROM prometheusQuery(ts, 'counter', start_time = 120, end_time = 120, step = 4000000000);

SELECT value FROM prometheusQuery(ts, 'increase(counter[4000000000])', time = 120);
SELECT arrayMap(s -> (toUnixTimestamp64Nano(s.1), s.2), samples) FROM prometheusQuery(ts, 'counter', start_time = 120, end_time = 120, step = '4000000000');

DROP TABLE ts;
