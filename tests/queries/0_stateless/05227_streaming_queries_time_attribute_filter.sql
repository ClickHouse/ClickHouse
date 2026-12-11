-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;

DROP TABLE IF EXISTS t_streaming_time_attribute;

CREATE TABLE t_streaming_time_attribute (ts DateTime64(3), x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_time_attribute VALUES ('2020-01-01 00:00:10.000', 1), ('2020-01-01 00:00:20.000', 2), ('2020-01-01 00:00:30.000', 3);

-- The time attribute can be filtered in WHERE.
SELECT x, timeAttribute() FROM t_streaming_time_attribute STREAM BOUNDED WATERMARK FOR ts AS ts WHERE timeAttribute() > '2020-01-01 00:00:15.000';

-- The time attribute has the value of the WATERMARK FOR column.
SELECT count() FROM t_streaming_time_attribute STREAM BOUNDED WATERMARK FOR ts AS ts WHERE timeAttribute() = ts;
