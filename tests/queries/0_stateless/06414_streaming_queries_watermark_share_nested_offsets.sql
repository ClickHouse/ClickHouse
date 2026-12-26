-- With share_nested_offsets = 0 the WATERMARK expression does not resolve `n` into a Nested of the independent `n.*` arrays.

SET flatten_nested = 1;

DROP TABLE IF EXISTS t0_ts;

CREATE TABLE t0_ts (ts DateTime, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY ts SETTINGS share_nested_offsets = 0;
INSERT INTO t0_ts VALUES ('2026-01-01 00:00:00', [3, 4], ['x']);
SELECT count() FROM t0_ts STREAM BOUNDED WATERMARK FOR ts AS if(length(n) > 0, ts, ts) SETTINGS enable_streaming_queries = 1; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t0_ts;
