-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;

CREATE TABLE t_streaming_bounded_time (ts DateTime, x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_bounded_time VALUES ('2020-01-01 00:00:10', 1);

-- A bounded stream reads the rows that the table has and ends: its rows have no time, and it has no windows.
SELECT x FROM t_streaming_bounded_time STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_bounded_time STREAM BOUNDED PROCTIME; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_bounded_time STREAM BOUNDED TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }

SELECT x FROM t_streaming_bounded_time STREAM BOUNDED;

DROP TABLE t_streaming_bounded_time;
