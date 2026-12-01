-- With forced aggregation in order and a descending table key, every shard must send its groups in the
-- initiator's merge order, or memory-bound merging returns a key once per shard.

DROP TABLE IF EXISTS t_reverse_key;
CREATE TABLE t_reverse_key (a Int32, b Int32) ENGINE = MergeTree ORDER BY a DESC;
INSERT INTO t_reverse_key VALUES (1, 2), (3, 4), (1, 5);

SET force_aggregation_in_order = 1;
SET enable_memory_bound_merging_of_aggregation_results = 1;
SET optimize_aggregation_in_order = 0;
SET prefer_localhost_replica = 1;
-- Every shard emits one group per block and the initiator flushes a merge batch after every step.
SET max_block_size = 1;

SELECT a, sum(b) FROM remote('127.0.0.{1,2}', currentDatabase(), t_reverse_key) GROUP BY a ORDER BY a
SETTINGS serialize_query_plan = 0;

SELECT count() > 0
FROM (EXPLAIN PIPELINE SELECT a, sum(b) FROM remote('127.0.0.{1,2}', currentDatabase(), t_reverse_key) GROUP BY a
      SETTINGS serialize_query_plan = 0)
WHERE explain ILIKE '%FinishAggregatingInOrderTransform%';

DROP TABLE t_reverse_key;
