-- A SQL user defined function does not read a stream.

SET enable_streaming_queries = 1;

CREATE FUNCTION f_06527_stream_in_function AS (v) -> v IN (SELECT x FROM t_06527_stream_in_function STREAM); -- { serverError ILLEGAL_STREAM }

-- A stream hidden behind a plain view is rejected the same way.
CREATE TABLE t_06527_stream_source (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE VIEW v_06527_stream AS SELECT x FROM t_06527_stream_source STREAM BOUNDED;

CREATE FUNCTION f_06527_stream_in_view AS (v) -> v IN (SELECT x FROM v_06527_stream); -- { serverError ILLEGAL_STREAM }

DROP TABLE v_06527_stream;
DROP TABLE t_06527_stream_source;
