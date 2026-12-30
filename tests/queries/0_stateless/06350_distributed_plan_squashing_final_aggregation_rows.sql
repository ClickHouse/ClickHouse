-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- A task of a distributed query plan combines the small chunks of final aggregation rows before it sends them,
-- also when they come from the buckets of a two-level merge.

DROP TABLE IF EXISTS t_final_rows_packets;
CREATE TABLE t_final_rows_packets (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_final_rows_packets SELECT number % 10000 FROM numbers(40000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0, enable_cascades_optimizer = 0;
SET distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2;
-- Shuffle the states of a partial aggregation and merge them in two tasks, which send the final rows to the initiator.
SET distributed_plan_force_shuffle_aggregation = 0, distributed_plan_partial_aggregation_before_shuffle = 1, distributed_plan_max_rows_to_broadcast = 100;
-- The partial aggregation gives its states in 256 buckets, and the merge gives the final rows of each bucket in a
-- chunk of its own. An aggregation with one input stream uses buckets only when external aggregation is allowed.
SET enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, max_bytes_before_external_group_by = '1G';
SET max_threads = 2, max_streams_for_merge_tree_reading = 2;

SELECT count(), sum(c), sum(k) FROM (SELECT k, count() AS c FROM t_final_rows_packets GROUP BY k);

SELECT k, count() AS c FROM t_final_rows_packets GROUP BY k FORMAT Null
  SETTINGS max_block_size = 65409, log_comment = '06350_final_rows';

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

-- With one packet for each bucket chunk, the initiator would receive more than 500 packets from the two tasks.
SELECT sum(tasks.ProfileEvents['StreamingExchangePacketsReceived']) BETWEEN 1 AND 100 AS few_packets
FROM system.query_log AS tasks
INNER JOIN (
    SELECT query_id FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
      AND log_comment = '06350_final_rows' AND type = 'QueryFinish') AS run
    ON tasks.initial_query_id = run.query_id
WHERE tasks.event_date >= yesterday() AND tasks.event_time >= now() - INTERVAL 10 MINUTE
  AND tasks.type = 'QueryFinish' AND endsWith(tasks.query_id, '::main');

DROP TABLE t_final_rows_packets;
