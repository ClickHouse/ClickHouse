-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The string time argument of prometheusQuery accepts an RFC3339 time, so its time zone offset is parsed here.
-- Expected behaviour: the 2026 changelog entry of https://github.com/ClickHouse/ClickHouse/pull/122808
-- ("String time arguments of prometheusQuery, timeSeriesSelector, and the timeSeries*ToGrid functions accept
-- RFC3339 too") and RFC 3339 section 5.6: the offset is 'Z', or a sign, two hour digits, a colon and two minute
-- digits, with the hour below 24 and the minute below 60.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_rfc3339_offset;

-- The samples timestamps carry their own time zone, so the instants below do not depend on the session time zone.
CREATE TABLE ts_rfc3339_offset (samples Array(Tuple(DateTime64(3, 'UTC'), Float64))) ENGINE = TimeSeries;

SELECT '-- the offset of a valid RFC3339 time moves the instant the query is evaluated at';
SELECT '2024-01-01T00:00:00.5Z', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5Z');
SELECT '2024-01-01T00:00:00.5+00:00', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+00:00');
SELECT '2024-01-01T00:00:00.5+02:30', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+02:30');
SELECT '2024-01-01T00:00:00.5-02:30', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5-02:30');
SELECT '2024-01-01T00:00:00.5+23:59', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+23:59');
SELECT '2024-01-01T00:00:00.5-23:59', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5-23:59');

SELECT '-- a missing colon, or a non-digit in any of the four digit positions, is not an offset';
SELECT timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+00000'); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+a0:00'); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+0a:00'); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+00:a0'); -- { serverError BAD_ARGUMENTS }
SELECT timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.5+00:0a'); -- { serverError BAD_ARGUMENTS }

SELECT '-- an out-of-range minute or hour is no RFC3339 offset, the parseDateTime64BestEffort fallback reads it';
-- A string that is no RFC3339 time falls back to parseDateTime64BestEffort, which is lenient
-- about the offset: it reads '+00:60' as one hour and '+24:00' as one day.
SELECT '+00:30', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.11111111111111111111+00:30');
SELECT '+00:60', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.11111111111111111111+00:60');
SELECT '+24:00', timestamp FROM prometheusQuery('ts_rfc3339_offset', '7', time = '2024-01-01T00:00:00.11111111111111111111+24:00');

DROP TABLE ts_rfc3339_offset;
