-- `group_by_each_block_no_merge` must reach the remote server inside a serialized query plan:
-- each of the ten input blocks emits both keys, so there are 20 rows, not 2.

SET enable_analyzer = 1;
-- The single remote shard must run the whole query (stage `Complete`), so the per-block result is not merged by the
-- initiator. Parallel replicas multiply the shard count by `max_parallel_replicas` and turn this into a two-stage
-- aggregation, which is fully merged on the initiator (see 04322).
SET enable_parallel_replicas = 0;
SET distributed_aggregation_memory_efficient = 0;

SELECT count()
FROM
(
    SELECT number % 2 AS k, count() FROM remote('127.0.0.2', numbers(100)) GROUP BY k
)
SETTINGS group_by_each_block_no_merge = 1, max_block_size = 10, max_threads = 1,
    serialize_query_plan = 1, prefer_localhost_replica = 0;

SELECT count()
FROM
(
    SELECT number % 2 AS k, count() FROM remote('127.0.0.2', numbers(100)) GROUP BY k
)
SETTINGS group_by_each_block_no_merge = 1, max_block_size = 10, max_threads = 1,
    serialize_query_plan = 0, prefer_localhost_replica = 0;
