-- Tags: distributed, no-parallel-replicas

-- A Distributed table is not read as a stream, also by an insert that the shards could run.

SET enable_streaming_queries = 1;
SET parallel_distributed_insert_select = 2;

CREATE TABLE t_stream_insert_src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_stream_insert_dst (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE d_stream_insert_src AS t_stream_insert_src ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_stream_insert_src);
CREATE TABLE d_stream_insert_dst AS t_stream_insert_dst ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_stream_insert_dst);

INSERT INTO d_stream_insert_dst SELECT x FROM d_stream_insert_src STREAM; -- { serverError ILLEGAL_STREAM }

DROP TABLE d_stream_insert_dst;
DROP TABLE d_stream_insert_src;
DROP TABLE t_stream_insert_dst;
DROP TABLE t_stream_insert_src;
