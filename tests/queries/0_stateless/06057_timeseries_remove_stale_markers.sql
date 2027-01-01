-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Function `timeSeriesRemoveStaleMarkers` removes the Prometheus stale markers (the NaN with bits 0x7ff0000000000002) from arrays of samples.

SET session_timezone = 'UTC';
SET enable_time_series_table = 1;

SELECT '-- the stale marker is removed, other NaNs and infinities are kept';
SELECT timeSeriesRemoveStaleMarkers([(100, 1.), (110, reinterpretAsFloat64(toUInt64(9218868437227405314))), (120, nan), (130, inf), (140, -inf), (150, 4.)]::Array(Tuple(UInt32, Float64)));

SELECT '-- NaNs with other payloads are not stale markers';
SELECT length(timeSeriesRemoveStaleMarkers([(1, reinterpretAsFloat64(toUInt64(9218868437227405313))), (2, reinterpretAsFloat64(toUInt64(9218868437227405315))), (3, reinterpretAsFloat64(toUInt64(18442240474082181122)))]::Array(Tuple(UInt32, Float64))));

SELECT '-- several rows: empty arrays, markers at the borders, rows without markers';
SELECT timeSeriesRemoveStaleMarkers(samples) FROM
(
    SELECT arrayJoin([
        [],
        [(1, reinterpretAsFloat64(toUInt64(9218868437227405314)))],
        [(1, 1.), (2, 2.)],
        [(1, reinterpretAsFloat64(toUInt64(9218868437227405314))), (2, 2.), (3, reinterpretAsFloat64(toUInt64(9218868437227405314)))],
        [(4, 4.), (5, nan)]
    ]::Array(Array(Tuple(UInt32, Float64)))) AS samples
);

SELECT '-- a block without stale markers';
SELECT timeSeriesRemoveStaleMarkers(samples) FROM (SELECT arrayJoin([[(1, 1.)], [], [(2, 2.), (3, nan)]]::Array(Array(Tuple(UInt32, Float64)))) AS samples);

SELECT '-- constant and non-constant arguments';
SELECT timeSeriesRemoveStaleMarkers(materialize([(1, 1.), (2, reinterpretAsFloat64(toUInt64(9218868437227405314)))]::Array(Tuple(UInt32, Float64)))) FROM numbers(2);

SELECT '-- DateTime64 timestamps and named tuples keep their types';
WITH [('2025-06-01 00:00:00'::DateTime64(3), 1.), ('2025-06-01 00:00:15'::DateTime64(3), reinterpretAsFloat64(toUInt64(9218868437227405314))), ('2025-06-01 00:00:30'::DateTime64(3), 3.)]::Array(Tuple(timestamp DateTime64(3), value Float64)) AS samples
SELECT timeSeriesRemoveStaleMarkers(samples) AS result, toTypeName(result);

SELECT '-- a Float32 value cannot hold the bits of a stale marker, the array is returned as it is';
SELECT timeSeriesRemoveStaleMarkers([(1, 1.), (2, nan)]::Array(Tuple(UInt32, Float32))) AS result, toTypeName(result);

SELECT '-- wrong arguments';
SELECT timeSeriesRemoveStaleMarkers([1., 2.]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesRemoveStaleMarkers([(1, 'a')]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesRemoveStaleMarkers([(1, 1., 2.)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesRemoveStaleMarkers([(1, 1.)], 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT '-- a range selector over buckets of samples removes the stale marker and keeps other NaNs';
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('job', 'a'),
    [(toDateTime64(100, 3), 1.), (toDateTime64(110, 3), reinterpretAsFloat64(toUInt64(9218868437227405314))),
     (toDateTime64(120, 3), nan), (toDateTime64(130, 3), 4.)]);
SELECT tags, samples FROM prometheusQuery(ts, 'm[1m]', time = 150);
SELECT tags, timestamp, value FROM prometheusQuery(ts, 'count_over_time(m[1m])', time = 150);
SELECT '-- the range selector reads the samples through timeSeriesRemoveStaleMarkers';
SELECT plan LIKE '%timeSeriesRemoveStaleMarkers%' AS removes_stale_markers
FROM (SELECT arrayStringConcat(groupArray(explain), '\n') AS plan FROM (EXPLAIN actions = 1 SELECT value FROM prometheusQuery(ts, 'count_over_time(m[1m])', time = 150)));
DROP TABLE ts;
