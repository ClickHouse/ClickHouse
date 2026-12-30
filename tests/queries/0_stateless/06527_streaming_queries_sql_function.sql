-- A SQL user defined function does not read a stream.

SET enable_streaming_queries = 1;

CREATE FUNCTION f_06527_stream_in_function AS (v) -> v IN (SELECT x FROM t_06527_stream_in_function STREAM); -- { serverError ILLEGAL_STREAM }
