-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_time_attribute_name_taken (ts DateTime64(3), __time_attribute DateTime64(3), x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_time_attribute_name_taken VALUES ('2020-01-01 00:00:10.000', '2021-01-01 00:00:00.000', 1);

-- A stream with WATERMARK gives every row a time under the name `__time_attribute`, so a table that has a column of that name cannot be read with WATERMARK.
SELECT * FROM t_streaming_time_attribute_name_taken STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }

-- Without WATERMARK the rows have no time, and the column is read as any other.
SELECT * FROM t_streaming_time_attribute_name_taken STREAM BOUNDED;

CREATE TABLE t_streaming_time_attribute_name_free (ts DateTime64(3), x UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_time_attribute_name_free VALUES ('2020-01-01 00:00:10.000', 1);

-- A subquery that reads a stream with WATERMARK cannot have a column of that name either, wherever the name comes from.
SELECT x, timeAttribute() FROM (SELECT DISTINCT x, ts + INTERVAL 100 SECOND AS __time_attribute FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts); -- { serverError ILLEGAL_STREAM }
SELECT * FROM (SELECT x, ts AS __time_attribute FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts); -- { serverError ILLEGAL_STREAM }
SELECT x, timeAttribute() FROM (SELECT DISTINCT a.x AS x, __time_attribute FROM t_streaming_time_attribute_name_free AS a STREAM BOUNDED WATERMARK FOR ts AS ts, t_streaming_time_attribute_name_taken AS b); -- { serverError ILLEGAL_STREAM }
SELECT * FROM (SELECT x, __time_attribute FROM t_streaming_time_attribute_name_taken UNION ALL SELECT x, ts FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts); -- { serverError ILLEGAL_STREAM }

-- Another name is free, and a subquery that reads a stream without WATERMARK has no stream columns.
SELECT x, event_time FROM (SELECT x, ts AS event_time FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts);
SELECT x, __time_attribute FROM (SELECT x, ts AS __time_attribute FROM t_streaming_time_attribute_name_free STREAM BOUNDED);

-- The same for a CTE, and for the names of the window columns.
WITH s AS (SELECT x, ts AS __time_attribute FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts) SELECT * FROM s; -- { serverError ILLEGAL_STREAM }
SELECT x, windowStart() FROM (SELECT DISTINCT x, ts AS __window_start FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts); -- { serverError ILLEGAL_STREAM }
SELECT * FROM (SELECT x, ts AS __window_end FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts); -- { serverError ILLEGAL_STREAM }

-- A lambda argument cannot have the name of a stream column either, even where no function reads that column.
SELECT arrayMap(__time_attribute -> timeAttribute(), [ts + INTERVAL 100 SECOND]) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
WITH a -> arrayMap(__time_attribute -> a, [ts + INTERVAL 100 SECOND]) AS f SELECT f(timeAttribute()) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT arrayMap(__time_attribute -> __time_attribute, [ts + INTERVAL 100 SECOND]), arrayMap(__time_attribute -> timeAttribute(), [ts + INTERVAL 100 SECOND]) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT e, f FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts ARRAY JOIN arrayMap(__time_attribute -> __time_attribute, [ts + INTERVAL 100 SECOND]) AS e, arrayMap(__time_attribute -> timeAttribute(), [ts + INTERVAL 100 SECOND]) AS f; -- { serverError ILLEGAL_STREAM }
SELECT arrayMap(__time_attribute -> __time_attribute + INTERVAL 1 SECOND, [ts]) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ILLEGAL_STREAM }
SELECT arrayMap(t -> timeAttribute(), [ts + INTERVAL 100 SECOND]) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts;
SELECT arrayMap(__time_attribute -> __time_attribute + INTERVAL 1 SECOND, [ts]) FROM t_streaming_time_attribute_name_free STREAM BOUNDED;

-- The argument of a lambda that is inlined is replaced by its value, so it cannot take the place of a stream column.
WITH __time_attribute -> (__time_attribute, timeAttribute()) AS f SELECT f(ts + INTERVAL 100 SECOND) FROM t_streaming_time_attribute_name_free STREAM BOUNDED WATERMARK FOR ts AS ts;
