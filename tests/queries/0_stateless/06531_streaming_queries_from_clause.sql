-- The FROM clause of a query over an unbounded stream.

SET enable_streaming_queries = 1;

CREATE TABLE t_stream_from_clause (x UInt64, a Array(UInt64)) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_table_from_clause (x UInt64) ENGINE = MergeTree ORDER BY x;

-- A subquery is checked when a view over it is created.
CREATE VIEW v_stream_from_clause AS SELECT x FROM (SELECT x FROM t_stream_from_clause STREAM ORDER BY x); -- { serverError ILLEGAL_STREAM }
CREATE VIEW v_stream_from_clause AS SELECT x FROM (SELECT x FROM t_stream_from_clause STREAM);

-- A stream is not joined.
SELECT x FROM t_stream_from_clause STREAM JOIN t_table_from_clause USING (x); -- { serverError ILLEGAL_STREAM }
SELECT t_stream_from_clause.x FROM t_stream_from_clause STREAM, t_table_from_clause; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_stream_from_clause STREAM ARRAY JOIN a; -- { serverError ILLEGAL_STREAM }

DROP TABLE v_stream_from_clause;
DROP TABLE t_table_from_clause;
DROP TABLE t_stream_from_clause;
