-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

-- A window clause is formatted back as it is written, also after IDLE TIMEOUT and for a table with an alias.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE');
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY INTERVAL 4 SECOND');
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 1 SECOND TUMBLE INTERVAL 1 HOUR');
SELECT formatQuerySingleLine('SELECT x FROM t AS a STREAM WATERMARK FOR ts AS ts HOP INTERVAL 1 DAY EVERY INTERVAL 6 HOUR WHERE x > 1');
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY INTERVAL 4 SECOND'));

-- A HOP whose slide is equal to its size is a TUMBLE.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 5 SECOND EVERY INTERVAL 5 SECOND');

-- A clause that is cut short is a syntax error.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts TUMBLE'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY 4 SECOND'); -- { serverError SYNTAX_ERROR }

CREATE TABLE t_streaming_window_clause (d Date, dt DateTime, ts DateTime64(3), x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_window_clause VALUES
    ('2020-01-01', '2020-01-01 00:00:10', '2020-01-01 00:00:10.000', 1),
    ('2020-01-01', '2020-01-01 00:00:20', '2020-01-01 00:00:20.000', 2),
    ('2020-01-02', '2020-01-01 00:00:30', '2020-01-01 00:00:30.000', 3);

-- A window is defined over the time of a stream that does not end.
SELECT x FROM t_streaming_window_clause STREAM TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM BOUNDED WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MINUTE; -- { serverError ILLEGAL_STREAM }

-- An interval is a whole number of units of the time: days for a Date, seconds for a DateTime, ticks for a DateTime64.
-- The whole interval counts and not its unit: 1000 milliseconds are one second.
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MONTH; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR d AS d TUMBLE INTERVAL 1 HOUR; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR dt AS dt TUMBLE INTERVAL 1500 MILLISECOND; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 1 MICROSECOND; -- { serverError ILLEGAL_STREAM }

-- An interval is not zero and not too large, and the slide is not above the size.
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 0 SECOND; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts TUMBLE INTERVAL 9223372036854775808 SECOND; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts HOP INTERVAL 1 SECOND EVERY INTERVAL 2 SECOND; -- { serverError ILLEGAL_STREAM }

-- A read with a window and without an aggregation returns the rows of the table.
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR d AS d TUMBLE INTERVAL 1 WEEK LIMIT 3;
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR dt AS dt TUMBLE INTERVAL 1 MINUTE LIMIT 3;
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY INTERVAL 4 SECOND LIMIT 3;
SELECT x FROM t_streaming_window_clause STREAM WATERMARK FOR dt AS dt TUMBLE INTERVAL 1000 MILLISECOND LIMIT 3;
