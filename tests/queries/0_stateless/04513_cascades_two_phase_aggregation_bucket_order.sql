
-- The memory-efficient distributed merge expects every input to deliver two-level buckets in
-- ascending order, so the two-phase split makes the partial step emit them that way.  Without
-- that a parallel flush would unite several bucket sequences into one exchange stream out of
-- order and the merge would emit some groups twice.  The query is repeated because such
-- duplication depends on chunk arrival order and would not appear on every run.

SET enable_cascades_optimizer = 1;
SET make_distributed_plan = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;
-- Force the two-level aggregation and the memory-efficient merge, and keep several threads so the
-- partial flush runs in parallel.
SET group_by_two_level_threshold = 1;
SET distributed_aggregation_memory_efficient = 1;
-- The four local tasks of a stage share `max_threads`, so each of them flushes with four threads. Without
-- `max_threads_min_free_memory_per_thread = 0` a server with little free memory would lower `max_threads`.
SET max_threads = 16;
SET max_threads_min_free_memory_per_thread = 0;
-- The adaptive aggregator sends no buckets when the bucket order is not required, so nothing would be out of order.
SET enable_adaptive_aggregator = 0;

DROP TABLE IF EXISTS agg_bo;
-- With the granularity fixed, every task reads enough granules for several streams.
CREATE TABLE agg_bo (k UInt64, s UInt64, g1 UInt16, g2 UInt16) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';

-- A large table-size hint makes Cascades pick the distributed two-phase plan (partial aggregation
-- per shard, gathered and merged) rather than reading and aggregating everything on one node.
SET param__internal_join_table_stat_hints = '{"agg_bo": {"cardinality": 600000000, "avg_row_bytes": 24, "distinct_keys": {"g1": 200, "g2": 150}}}';

INSERT INTO agg_bo SELECT number, number % 500, number % 200, intDiv(number, 40) % 150 FROM numbers(1000000);

-- Every output row must be a distinct group; a duplicated group means partial states were
-- not merged.  10 repetitions because a single run can pass by chance.
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT throwIf(count() != uniqExact((g1, g2)), 'duplicate groups in two-phase aggregation') FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0, log_processors_profiles = 1, log_comment = '04513_flush_streams';

-- The result must also match the non-distributed baseline.
SELECT count(), uniqExact((g1, g2)), sum(u) FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT count(), uniqExact((g1, g2)), sum(u) FROM (SELECT g1, g2, uniqExact(s) AS u FROM agg_bo GROUP BY g1, g2)
SETTINGS enable_cascades_optimizer = 0, make_distributed_plan = 0;

-- The checks above prove nothing if every task flushes its buckets in one stream, or if no merge reads them by bucket.
SET make_distributed_plan = 0, enable_cascades_optimizer = 0;
SYSTEM FLUSH LOGS query_log, processors_profile_log;
SELECT 'a task flushes several streams:', max(streams_with_rows) > 1, 'they are merged by bucket:', sum(merges_by_bucket) > 0
FROM
(
    SELECT
        countIf(name = 'ConvertingAggregatedToChunksWithMergingSource' AND output_rows > 0) AS streams_with_rows,
        countIf(name = 'GroupingAggregatedTransform') AS merges_by_bucket
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase()
          AND log_comment = '04513_flush_streams' AND type = 'QueryFinish' AND is_initial_query)
    GROUP BY query_id
);

DROP TABLE agg_bo;
