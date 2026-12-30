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
