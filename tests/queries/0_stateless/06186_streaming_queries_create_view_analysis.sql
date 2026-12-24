SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_create_view (x UInt64, ts DateTime64(3))
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- A view over an unbounded stream is created, and the time of a row has the type of the WATERMARK FOR column.
CREATE VIEW v_streaming_create_view_unbounded AS SELECT x, timeAttribute() AS event_time FROM t_streaming_create_view STREAM WATERMARK FOR ts AS ts;

-- A query that an unbounded stream does not support is rejected when the view is created.
CREATE VIEW v_streaming_create_view_rejected AS SELECT x FROM t_streaming_create_view STREAM ORDER BY x; -- { serverError ILLEGAL_STREAM }

-- The same query over a bounded stream is accepted.
CREATE VIEW v_streaming_create_view_bounded AS SELECT x FROM t_streaming_create_view STREAM BOUNDED ORDER BY x;

SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table LIKE 'v_streaming_create_view_%' ORDER BY table, position;

DROP VIEW v_streaming_create_view_bounded;
DROP VIEW v_streaming_create_view_unbounded;
DROP TABLE t_streaming_create_view;
