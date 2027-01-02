-- Tags: no-fasttest
-- ^^ ANTLR4 support is disabled in the fast-test build, and the PromQL
-- grammar requires it.

-- Regression test: `offset` inside a range selector (e.g. `rate(m[2m] offset 5m)`)
-- used to fail with "Illegal type Decimal(18, 0) of argument of function
-- toIntervalNanosecond": the transpiled `timestamp + INTERVAL x` expression always
-- picked the nanosecond interval regardless of the timestamp scale, and passed the
-- offset as a Decimal literal, which the interval functions do not accept.

SET allow_experimental_time_series_table = 1;
SET allow_experimental_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC'; -- the reference contains rendered DateTime64 values

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('l', 'a'), [(toDateTime64(1000000, 3), 1.0), (toDateTime64(1000060, 3), 2.0), (toDateTime64(1000120, 3), 3.0)]);

-- The failing case: offset in a range selector, instant query (default timestamps are DateTime64(3)).
SELECT 'rate with offset, instant:';
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'rate(m[2m] offset 5m)', time = 1000420) ORDER BY ALL;

-- `rate(m[2m] offset 5m)` evaluated at T must equal `rate(m[2m])` evaluated at T - 300.
SELECT 'offset is equivalent to shifting the evaluation time:';
SELECT (SELECT groupArray(value) FROM prometheusQuery(ts, 'rate(m[2m] offset 5m)', time = 1000420))
     = (SELECT groupArray(value) FROM prometheusQuery(ts, 'rate(m[2m])', time = 1000120));

SELECT 'increase with offset, range:';
SELECT tags, samples FROM prometheusQuery(ts, 'increase(m[2m] offset 1m)', start_time = 1000180, end_time = 1000300, step = 60) ORDER BY ALL;

-- Instant-vector offset took a different code path and worked before; keep it covered.
SELECT 'plain vector offset, range:';
SELECT tags, samples FROM prometheusQuery(ts, 'm offset 5m', start_time = 1000300, end_time = 1000400, step = 100) ORDER BY ALL;

DROP TABLE ts;

-- Nanosecond timestamps exercise the toIntervalNanosecond branch, including a sub-second offset.
DROP TABLE IF EXISTS ts_ns;

-- The samples are stored with nanosecond timestamps.
CREATE TABLE ts_ns (samples Array(Tuple(DateTime64(9, 'UTC'), Float64))) ENGINE = TimeSeries;

INSERT INTO ts_ns (metric_name, tags, samples) VALUES
    ('n', map(), [(toDateTime64('1970-01-12 13:46:40.000000001', 9, 'UTC'), 10.0), (toDateTime64('1970-01-12 13:47:40.000000001', 9, 'UTC'), 20.0)]);

SELECT 'nanosecond timestamps, sub-second offset:';
SELECT tags, timestamp, value FROM prometheusQuery(ts_ns, 'last_over_time(n[2m] offset 500ms)', time = 1000160.5) ORDER BY ALL;

DROP TABLE ts_ns;
