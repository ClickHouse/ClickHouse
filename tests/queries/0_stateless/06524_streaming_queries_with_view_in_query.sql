-- Tags: no-parallel-replicas

-- A query that reads a stream and a view. https://github.com/ClickHouse/ClickHouse/issues/99868

SET enable_streaming_queries = 1;

CREATE TABLE t_stream_with_view (ts DateTime, x UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_table_with_view (ts DateTime, x UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE VIEW v_with_view AS SELECT ts, x FROM t_table_with_view;

INSERT INTO t_stream_with_view VALUES ('2020-01-01 00:00:10', 5);
INSERT INTO t_stream_with_view VALUES ('2020-01-01 00:00:10', 1);
INSERT INTO t_table_with_view VALUES ('2020-01-01 00:00:10', 1);

SELECT 'The stream reads its time';
(SELECT timeAttribute() AS ts FROM t_stream_with_view STREAM WATERMARK FOR ts AS ts LIMIT 1) UNION ALL (SELECT ts FROM v_with_view LIMIT 1);

SELECT 'The stream has a table filter';
(SELECT x FROM t_stream_with_view STREAM LIMIT 1) UNION ALL (SELECT x FROM v_with_view LIMIT 1)
SETTINGS additional_table_filters = {'t_stream_with_view': 'x != 5'};

SELECT 'The stream is in a set of a query with extremes';
SELECT number FROM numbers(3) WHERE number IN ((SELECT x FROM t_stream_with_view STREAM LIMIT 1) UNION ALL (SELECT x FROM v_with_view LIMIT 1))
SETTINGS extremes = 1;

DROP TABLE v_with_view;
DROP TABLE t_table_with_view;
DROP TABLE t_stream_with_view;
