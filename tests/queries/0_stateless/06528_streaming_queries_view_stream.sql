-- Tags: no-parallel-replicas

-- A view whose query reads an unbounded stream is read with STREAM.

SET enable_streaming_queries = 1;

CREATE TABLE t_view_stream (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_view_stream VALUES (1);

CREATE VIEW v_view_stream AS SELECT x FROM t_view_stream STREAM;
CREATE VIEW v_view_table AS SELECT x FROM t_view_stream;
CREATE VIEW v_view_stream_param AS SELECT x FROM t_view_stream STREAM WHERE x >= {a:UInt64};

SELECT 'A view over a stream';
SELECT x FROM v_view_stream STREAM LIMIT 1;
SELECT x FROM v_view_stream SETTINGS analyzer_inline_views = 0; -- { serverError ILLEGAL_STREAM }
SELECT x FROM v_view_stream SETTINGS analyzer_inline_views = 1; -- { serverError ILLEGAL_STREAM }
SELECT x FROM v_view_stream STREAM BOUNDED; -- { serverError ILLEGAL_STREAM }

SELECT 'A view over a table';
SELECT x FROM v_view_table STREAM LIMIT 1; -- { serverError ILLEGAL_STREAM }

SELECT 'A parameterized view over a stream';
SELECT x FROM v_view_stream_param(a = 1) STREAM LIMIT 1;

SELECT 'The columns of a view over a stream are taken in a session with extremes';
SET extremes = 1;
CREATE VIEW v_view_stream_extremes AS SELECT x FROM t_view_stream STREAM;
SELECT number FROM numbers(3) WHERE number IN (SELECT x FROM v_view_stream_param(a = 1) STREAM LIMIT 1);
SET extremes = 0;

SELECT 'A query over a subquery that reads a stream is checked when a view is created';
CREATE VIEW v_view_stream_order AS SELECT x FROM (SELECT x FROM t_view_stream STREAM) ORDER BY x; -- { serverError ILLEGAL_STREAM }

DROP TABLE v_view_stream_extremes;
DROP TABLE v_view_stream_param;
DROP TABLE v_view_table;
DROP TABLE v_view_stream;
DROP TABLE t_view_stream;
