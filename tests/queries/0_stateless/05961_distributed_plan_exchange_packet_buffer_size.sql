-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- A task of a distributed query plan sizes the buffer of an exchange packet to its chunk.

DROP TABLE IF EXISTS t_exchange_packet_buffer;
-- Without column statistics the planner aggregates partially before the shuffle.
CREATE TABLE t_exchange_packet_buffer (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
-- a merge between planning and the worker read would invalidate the planned part names
SYSTEM STOP MERGES t_exchange_packet_buffer;
INSERT INTO t_exchange_packet_buffer SELECT number % 20000 FROM numbers(100000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;
SET distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2;
-- Shuffle aggregation states, not rows: small chunks of rows are combined before the exchange.
SET enable_cascades_optimizer = 0, distributed_plan_force_shuffle_aggregation = 0, distributed_plan_partial_aggregation_before_shuffle = 1;

-- The two-level aggregator of each reading task gives 256 buckets of about 40 keys, and the shuffle
-- divides each bucket between two destinations: about 512 small packets from each task.
-- Aggregation in the order of the key has no buckets. A task that reads with one stream uses two levels
-- only with a threshold for external aggregation; the threshold is too large to write data to disk.
-- `max_threads` and `max_streams_for_merge_tree_reading` fix the number of streams.
SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_exchange_packet_buffer GROUP BY k)
  SETTINGS enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    optimize_aggregation_in_order = 0, max_bytes_before_external_group_by = '100G', max_bytes_ratio_before_external_group_by = 0,
    max_threads = 2, max_streams_for_merge_tree_reading = 2, log_comment = '05961_packet_buffer';

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

-- With a buffer of the default size, the tasks would allocate 1 MiB for each packet.
SELECT
    sum(tasks.ProfileEvents['StreamingExchangePacketsSent']) >= 256 AS many_packets,
    sum(tasks.ProfileEvents['IOBufferAllocBytes']) < 262144 * sum(tasks.ProfileEvents['StreamingExchangePacketsSent']) AS small_buffers
FROM system.query_log AS tasks
INNER JOIN (
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
      AND log_comment = '05961_packet_buffer' AND type = 'QueryFinish') AS run
    ON tasks.initial_query_id = run.query_id
WHERE tasks.event_date >= yesterday() AND tasks.event_time >= now() - INTERVAL 10 MINUTE
  AND tasks.type = 'QueryFinish' AND tasks.query_id != run.query_id;

DROP TABLE t_exchange_packet_buffer;
