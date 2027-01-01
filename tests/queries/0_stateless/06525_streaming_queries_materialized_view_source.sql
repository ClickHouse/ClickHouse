-- Tags: no-parallel-replicas

-- A materialized view that is filled by inserts runs its query over the inserted rows: it does not read a stream.

SET enable_streaming_queries = 1;

CREATE TABLE t_mv_source (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_mv_target (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE MATERIALIZED VIEW mv_stream_source TO t_mv_target AS SELECT x FROM t_mv_source STREAM; -- { serverError QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW }

CREATE MATERIALIZED VIEW mv_stream_source TO t_mv_target AS SELECT x FROM t_mv_source;
ALTER TABLE mv_stream_source MODIFY QUERY SELECT x FROM t_mv_source STREAM; -- { serverError QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW }

DROP TABLE mv_stream_source;
DROP TABLE t_mv_target;
DROP TABLE t_mv_source;
