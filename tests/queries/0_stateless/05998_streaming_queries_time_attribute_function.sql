-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_time_attribute_function (d Date, dt DateTime, ts DateTime64(3), x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_time_attribute_function VALUES
    ('2020-01-01', '2020-01-01 00:00:10', '2020-01-01 00:00:10.000', 1),
    ('2020-01-01', '2020-01-01 00:00:20', '2020-01-01 00:00:20.000', 2),
    ('2020-01-02', '2020-01-01 00:00:30', '2020-01-01 00:00:30.000', 3);

-- The function gives the time of each row: for a row of a table, the value of its WATERMARK FOR column.
SELECT x, timeAttribute(), toTypeName(timeAttribute()) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR d AS d ORDER BY x;
SELECT x, timeAttribute(), toTypeName(timeAttribute()) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR dt AS dt - INTERVAL 5 SECOND ORDER BY x;
SELECT x, timeAttribute(), toTypeName(timeAttribute()) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts - INTERVAL 5 SECOND ORDER BY x;

-- The call stays a function in the query tree: it is not a column of the table.
EXPLAIN QUERY TREE SELECT timeAttribute() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts;

-- The column is named as the call is written, and * does not return the time.
SELECT *, timeAttribute() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts ORDER BY x FORMAT TSVWithNames;

-- In ORDER BY, as a GROUP BY key (also through GROUP BY ALL), in HAVING, inside an aggregate function, and under an alias that WHERE reads.
SELECT x FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts ORDER BY timeAttribute() DESC;
SELECT timeAttribute(), count() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR d AS d GROUP BY timeAttribute() ORDER BY timeAttribute();
SELECT timeAttribute(), count() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR d AS d GROUP BY timeAttribute() HAVING timeAttribute() > '2020-01-01' ORDER BY timeAttribute();
SELECT timeAttribute(), count() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR d AS d GROUP BY ALL ORDER BY timeAttribute();
SELECT toDate(timeAttribute()), count() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts GROUP BY ALL ORDER BY 1;
SELECT d, max(timeAttribute()) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts WHERE timeAttribute() > '2020-01-01 00:00:15.000' GROUP BY d ORDER BY d;
SELECT x, timeAttribute() AS event_time FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts WHERE event_time > '2020-01-01 00:00:15.000' ORDER BY x;

-- rowTime is another name of the function.
SELECT x, rowTime() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts ORDER BY x;

-- A stream without WATERMARK has no time attribute.
SELECT timeAttribute() FROM t_streaming_time_attribute_function STREAM BOUNDED; -- { serverError ILLEGAL_STREAM }

-- A table and a table function that are not read as a stream have none.
SELECT timeAttribute() FROM t_streaming_time_attribute_function; -- { serverError ILLEGAL_STREAM }
SELECT timeAttribute() FROM numbers(3); -- { serverError ILLEGAL_STREAM }

-- After an aggregation the rows have no time, unless the call is a key.
SELECT x, timeAttribute() FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts GROUP BY x; -- { serverError ILLEGAL_STREAM }

-- After a join the rows have a time only when the join writes it, and this join does not.
SELECT count(timeAttribute())
FROM t_streaming_time_attribute_function AS a STREAM BOUNDED WATERMARK FOR ts AS ts,
     t_streaming_time_attribute_function AS b STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }

-- The call cannot stand in the arguments of a table function.
SELECT 1 FROM numbers(toUInt64(timeAttribute())); -- { serverError ILLEGAL_STREAM }

-- The function takes no arguments, no parameters and no NULLS modifier.
SELECT timeAttribute(ts) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeAttribute(1)(ts) FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
SELECT timeAttribute() IGNORE NULLS FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError SYNTAX_ERROR }
SELECT timeAttribute() RESPECT NULLS FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError SYNTAX_ERROR }

-- An expression of FROM sees only the table expressions before it: a subquery later in FROM is not resolved yet and is not a source.
SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [timeAttribute()] AS t JOIN (SELECT 1 AS c) AS b ON 1; -- { serverError ILLEGAL_STREAM }
SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [timeAttribute()] AS t JOIN (SELECT x FROM t_streaming_time_attribute_function) AS b ON 1; -- { serverError ILLEGAL_STREAM }
SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [timeAttribute()] AS t JOIN (SELECT p.x FROM t_streaming_time_attribute_function AS p JOIN t_streaming_time_attribute_function AS q ON p.x = q.x) AS b ON 1; -- { serverError ILLEGAL_STREAM }
SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [timeAttribute()] AS t JOIN (SELECT 1 AS c UNION ALL SELECT 2) AS b ON 1; -- { serverError ILLEGAL_STREAM }
WITH s AS (SELECT 1 AS c) SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [timeAttribute()] AS t JOIN s ON 1; -- { serverError ILLEGAL_STREAM }
SELECT timeAttribute() AS c0 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [c0] AS t JOIN (SELECT 1 AS c) AS b ON 1; -- { serverError ILLEGAL_STREAM }
SELECT 1 FROM t_streaming_time_attribute_function AS a JOIN t_streaming_time_attribute_function AS b ON timeAttribute() = b.ts JOIN (SELECT 1 AS c) AS s ON 1; -- { serverError ILLEGAL_STREAM }
SELECT 1 FROM t_streaming_time_attribute_function AS a ARRAY JOIN [windowStart()] AS t JOIN (SELECT 1 AS c) AS b ON 1; -- { serverError ILLEGAL_STREAM }

-- A subquery that reads a stream still gives its own rows a time when it is joined with a later subquery.
SELECT a.x, a.t FROM (SELECT x, timeAttribute() AS t FROM t_streaming_time_attribute_function STREAM BOUNDED WATERMARK FOR ts AS ts) AS a JOIN (SELECT 1 AS c) AS b ON 1 ORDER BY a.x;
