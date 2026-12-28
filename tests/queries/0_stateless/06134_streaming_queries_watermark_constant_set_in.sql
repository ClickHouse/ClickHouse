-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;

DROP TABLE IF EXISTS t_streaming_watermark_constant_set;
CREATE TABLE t_streaming_watermark_constant_set (ts DateTime, x UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY ts SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_streaming_watermark_constant_set VALUES ('2025-01-01 00:00:10', 1, 'a'), ('2025-01-01 00:00:20', 2, 'b');

-- A constant set on the right of IN is a per-row expression, so it is allowed in a WATERMARK expression.
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(ts IN ('2025-01-01 00:00:10'), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(ts NOT IN ('2025-01-01 00:00:10'), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if((ts, x) IN (('2025-01-01 00:00:10', 1)), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(s IN ('a', 'c'), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(x IN (1, NULL), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(x IN (1, NULL), ts - INTERVAL 5 SECOND, ts) ORDER BY x SETTINGS transform_null_in = 1;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(arrayExists(y -> y IN (1, 3), [x]), ts - INTERVAL 5 SECOND, ts) ORDER BY x;

-- Folding removes x from the metadata read, but the original expression still names it.
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(x IN (-1), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(isNull(x), ts - INTERVAL 5 SECOND, ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(0 AND x > 1, ts - INTERVAL 5 SECOND, ts) ORDER BY x;

-- The other branch of `if` throws, so a wrong IN result for any row fails the query.
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(ts IN ('2025-01-01 00:00:10', '2025-01-01 00:00:20'), ts, ts + throwIf(materialize(1), 'IN must match every row')) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(ts IN ('2025-01-01 00:00:30'), ts + throwIf(materialize(1), 'IN must match no row'), ts) ORDER BY x;
SELECT x FROM t_streaming_watermark_constant_set STREAM BOUNDED WATERMARK FOR ts AS if(ts IN ('2025-01-01 00:00:10'), ts + throwIf(materialize(1), 'IN matched'), ts) ORDER BY x; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

DROP TABLE t_streaming_watermark_constant_set;
