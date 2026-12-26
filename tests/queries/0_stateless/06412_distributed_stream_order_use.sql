-- Tags: shard
-- Tag shard: the test reads a Distributed table over test_cluster_two_shard_three_replicas_localhost, so it needs the loopback shard addresses 127.0.0.2 and 127.0.0.3.

-- `allowReadingShardsFromSeveralReplicas` walks up from every `ReadFromRemote` and asks each ancestor whether it
-- uses the order of its input streams (`getStreamOrderUse`). When an ancestor needs that order the shard is read
-- from one replica (`PoolMode::GET_ONE`), otherwise the offset based parallel replicas of a shard share its read
-- (`GET_MANY`, ReadFromRemote.cpp:1030). The decision is visible in the number of secondary queries the initiator
-- starts: one per shard when the order is needed, one per replica of every shard when it is not.
-- Covered here are the two ancestors that need the order and that no test reaches yet: a `PASTE JOIN` (a `YShaped`
-- join pipeline) and an aggregation in order, the second one against a contrast query over the same read.

DROP TABLE IF EXISTS t_stream_order;
DROP TABLE IF EXISTS d_stream_order;

-- The sampling key is what the offset based replicas of a shard slice its read by, so the shard table needs one.
CREATE TABLE t_stream_order (a UInt64) ENGINE = MergeTree ORDER BY intHash32(a) SAMPLE BY intHash32(a);
INSERT INTO t_stream_order SELECT number FROM numbers(10);
CREATE TABLE d_stream_order AS t_stream_order
ENGINE = Distributed(test_cluster_two_shard_three_replicas_localhost, currentDatabase(), t_stream_order, a);

-- `sampling_key` is an offset based mode, so `canUseOffsetParallelReplicas()` is true and the pool mode of the read
-- decides how many replicas of a shard take part. The mode needs no `parallel_replicas_custom_key`, which the
-- planner clears again for a query over more than one table expression (Planner.cpp:1236); so, unlike with a custom
-- key, the decision is engaged for the join of statement 1 too. Both shards stay remote, and none may be skipped.
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_mode = 0,
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_mode = 'sampling_key',
    prefer_localhost_replica = 0, use_hedged_requests = 0,
    optimize_skip_unused_shards = 0, distributed_group_by_no_merge = 0,
    enable_memory_bound_merging_of_aggregation_results = 0, log_queries = 1;

SELECT '-- 1. a PASTE JOIN over the distributed table';
-- PASTE JOIN is a horizontal concatenation by row position, documented in
-- docs/reference/statements/select/join.mdx: "If the subqueries return a different number of rows, extra rows
-- will be cut". The left side has 100 rows and the two shards together have 20, so 20 rows are left. The left side
-- is the longer one on purpose: `PasteJoinAlgorithm::merge` stops as soon as one input is exhausted
-- (PasteJoinTransform.cpp:96), so only the shorter side is read to its end. With the distributed read on the
-- shorter side every secondary query reaches its end and is logged, instead of being cancelled mid flight.
-- `PasteJoin::pipelineType()` is `YShaped`, so the join needs the order of both of its inputs and every shard is
-- read from one replica; without that decision its right input would be the three replica streams of each shard.
SELECT count()
FROM numbers(100) AS n
PASTE JOIN d_stream_order
SETTINGS query_plan_join_swap_table = 'false', log_comment = 'so_paste_join';

SELECT '-- 2. an aggregation in order over the distributed table';
-- `force_aggregation_in_order` makes the `AggregatingStep` in order whatever the input is sorted by
-- (PlannerSteps.cpp:911); the `UNION ALL` keeps the aggregation on the initiator, right above the remote read.
-- Aggregation in order emits one row per key only while its input streams stay sorted, so the 10 keys and the
-- 20 + 5 rows behind them also assert that the read did not fall apart into several unordered replica streams.
SELECT count(), sum(c)
FROM (SELECT a, count() AS c FROM (SELECT a FROM d_stream_order UNION ALL SELECT number AS a FROM numbers(5)) GROUP BY a)
SETTINGS force_aggregation_in_order = 1, log_comment = 'so_aggregation_in_order';

SELECT '-- 3. the same read under an aggregation that is not in order';
-- The contrast for statement 2: `aggregating->inOrder()` is false here, so the order of the streams is ignored
-- and the replicas of a shard may share its read. Each of the two shards holds the same 10 rows 0 to 9.
SELECT sum(a)
FROM (SELECT a FROM d_stream_order)
SETTINGS log_comment = 'so_aggregation_any_order';

SELECT '-- 4. secondary queries: one per shard when the order is needed, one per replica of a shard when not';
SYSTEM FLUSH LOGS query_log;

-- `LIMIT 1 BY log_comment` over the newest initial query of each comment keeps this invocation only, so a rerun
-- in the same database (`clickhouse-test --database`) does not add the secondary queries of the earlier runs.
SELECT initial.log_comment, count()
FROM system.query_log AS secondary
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
        AND log_comment IN ('so_paste_join', 'so_aggregation_in_order', 'so_aggregation_any_order')
    ORDER BY event_time_microseconds DESC
    LIMIT 1 BY log_comment
) AS initial ON secondary.initial_query_id = initial.query_id
WHERE secondary.event_date >= yesterday() AND NOT secondary.is_initial_query AND secondary.type = 'QueryFinish'
GROUP BY initial.log_comment
ORDER BY initial.log_comment
SETTINGS enable_parallel_replicas = 0;

DROP TABLE d_stream_order;
DROP TABLE t_stream_order;
