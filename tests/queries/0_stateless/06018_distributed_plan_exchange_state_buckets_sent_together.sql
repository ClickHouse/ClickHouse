-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- A task of a distributed query plan sends the small packets of the buckets of aggregation states together.

DROP TABLE IF EXISTS t_exchange_state_buckets;
CREATE TABLE t_exchange_state_buckets (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_exchange_state_buckets SELECT number % 10000 FROM numbers(40000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0, enable_cascades_optimizer = 0;
SET distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2;
-- Shuffle the states of a partial aggregation: the table has more groups than `distributed_plan_max_rows_to_broadcast`.
SET distributed_plan_force_shuffle_aggregation = 0, distributed_plan_partial_aggregation_before_shuffle = 1, distributed_plan_max_rows_to_broadcast = 100;
-- The number of groups is estimated from the row count, as without statistics, not from the compressed size of `k`:
-- with a randomized default codec `ZSTD(3)` the repeated sequence of values compresses to a few bits per row, which
-- estimates fewer groups than `distributed_plan_max_rows_to_broadcast` and gives a partial aggregation without a shuffle.
SET estimate_distinct_values_from_metadata = 0;
-- The partial aggregation gives its states in 256 buckets, each in a chunk of its own. An aggregation
-- with one input stream uses buckets only when external aggregation is allowed.
SET enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, max_bytes_before_external_group_by = '1G';
SET max_threads = 2, max_streams_for_merge_tree_reading = 2;

SELECT count(), sum(c), sum(k) FROM (SELECT k, count() AS c FROM t_exchange_state_buckets GROUP BY k)
  SETTINGS distributed_plan_exchange_max_held_state_packet_bytes = 0, log_comment = '06018_each_packet_at_once';

SELECT count(), sum(c), sum(k) FROM (SELECT k, count() AS c FROM t_exchange_state_buckets GROUP BY k)
  SETTINGS distributed_plan_exchange_max_held_state_packet_bytes = 65536, log_comment = '06018_packets_together';

-- A small limit, so the kept packets reach it many times. Only the result is checked.
SELECT count(), sum(c), sum(k) FROM (SELECT k, count() AS c FROM t_exchange_state_buckets GROUP BY k)
  SETTINGS distributed_plan_exchange_max_held_state_packet_bytes = 1000;

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

-- The shuffle cuts each of the 256 buckets for two destinations: more than 500 packets. When each
-- packet is sent at once, each needs a write to the socket. When they are kept, one write sends many.
SELECT
    run.log_comment,
    sum(tasks.ProfileEvents['StreamingExchangePacketsSent']) > 500 AS many_packets,
    sum(tasks.ProfileEvents['StreamingExchangeSendCalls']) * 4 < sum(tasks.ProfileEvents['StreamingExchangePacketsSent']) AS few_writes
FROM system.query_log AS tasks
INNER JOIN (
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
      AND log_comment IN ('06018_each_packet_at_once', '06018_packets_together') AND type = 'QueryFinish') AS run
    ON tasks.initial_query_id = run.query_id
WHERE tasks.event_date >= yesterday() AND tasks.event_time >= now() - INTERVAL 10 MINUTE
  AND tasks.type = 'QueryFinish' AND tasks.query_id != run.query_id
GROUP BY run.log_comment
ORDER BY run.log_comment;

DROP TABLE t_exchange_state_buckets;
