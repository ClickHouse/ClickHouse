-- A stream is read on this server, also when parallel replicas with a custom key are enabled.

SET enable_streaming_queries = 1;

CREATE TABLE t_stream_custom_key (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_stream_custom_key VALUES (1);

SELECT x FROM t_stream_custom_key STREAM LIMIT 1
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_mode = 'custom_key_sampling',
    parallel_replicas_custom_key = 'x', cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_mode = 0;

DROP TABLE t_stream_custom_key;
