-- Tags: shard, no-parallel-replicas

SET enable_streaming_queries = 1;

CREATE TABLE t_streaming_marshalling (ts DateTime('UTC'), id UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_marshalling VALUES ('2020-01-01 00:00:10', 1), ('2020-01-01 00:00:20', 2), ('2020-01-01 00:00:30', 3);

CREATE VIEW v_streaming_marshalling AS SELECT id FROM t_streaming_marshalling STREAM WATERMARK FOR ts AS ts;
CREATE TABLE m_streaming_marshalling ENGINE = Merge(currentDatabase(), '^v_streaming_marshalling$');

-- The stream is unbounded: the inner LIMIT ends the read.
-- With one thread, the shards number the chunks before they serialize them in parallel.
SET prefer_localhost_replica = 0, enable_parallel_blocks_marshalling = 1, max_threads = 1, max_block_size = 1;

SELECT id FROM (SELECT id FROM remote('127.0.0.{1,2}', currentDatabase(), m_streaming_marshalling) LIMIT 1 BY id LIMIT 3) ORDER BY id;
SELECT id FROM (SELECT id FROM remote('127.0.0.{1,2}', currentDatabase(), m_streaming_marshalling) LIMIT 6) ORDER BY id;

DROP TABLE m_streaming_marshalling;
DROP VIEW v_streaming_marshalling;
DROP TABLE t_streaming_marshalling;
