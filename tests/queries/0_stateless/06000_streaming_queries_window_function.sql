-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_window_function (d Date, dt DateTime, ts DateTime64(6), x UInt64, windowStart UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_window_function VALUES
    ('2020-01-01', '2020-01-01 00:00:10', '2020-01-01 00:00:10.000000', 1, 10),
    ('2020-01-01', '2020-01-01 00:00:20', '2020-01-01 00:00:20.000000', 2, 20),
    ('2020-01-02', '2020-01-01 00:00:30', '2020-01-01 00:00:30.000000', 3, 30);

-- The start and the end of a window are functions of the type of the time of the stream.
EXPLAIN QUERY TREE SELECT windowStart(), windowEnd(), count() FROM t_streaming_window_function STREAM WATERMARK FOR d AS d TUMBLE INTERVAL 1 DAY;
EXPLAIN QUERY TREE SELECT windowStart(), windowEnd(), count() FROM t_streaming_window_function STREAM WATERMARK FOR dt AS dt TUMBLE INTERVAL 1 MINUTE;
EXPLAIN QUERY TREE SELECT windowStart(), windowEnd(), count() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts HOP INTERVAL 1 MINUTE EVERY INTERVAL 10 SECOND;

-- A query without a window has none.
SELECT windowStart() FROM t_streaming_window_function; -- { serverError ILLEGAL_STREAM }
SELECT windowStart() FROM t_streaming_window_function STREAM BOUNDED; -- { serverError ILLEGAL_STREAM }
SELECT windowEnd(), count() FROM t_streaming_window_function STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }

-- A row of the table has no window: not in WHERE, not in a GROUP BY key, not inside an aggregate function, also under an alias.
SELECT count() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE WHERE windowStart() > '2020-01-01 00:00:00.000000'; -- { serverError ILLEGAL_STREAM }
SELECT count() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE GROUP BY windowStart(); -- { serverError ILLEGAL_STREAM }
SELECT max(windowEnd()) FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }
SELECT windowStart() AS window_start, count() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE WHERE window_start > '2020-01-01 00:00:00.000000'; -- { serverError ILLEGAL_STREAM }

-- A query with a window and without an aggregation has none.
SELECT x, windowStart() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }
SELECT x, windowEnd() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts HOP INTERVAL 1 MINUTE EVERY INTERVAL 10 SECOND; -- { serverError ILLEGAL_STREAM }

-- A window aggregation is not supported yet.
SELECT windowStart(), windowEnd(), count() FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }

-- A column of the table with the name of a function of the window is a column as any other.
SELECT x, windowStart FROM t_streaming_window_function STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE LIMIT 3;
