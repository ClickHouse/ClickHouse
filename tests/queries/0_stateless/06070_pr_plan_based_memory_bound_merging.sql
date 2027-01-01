-- Plan-based parallel replicas merge the aggregation results of the replicas with memory-bound merging, as query-based
-- ones do: the initiator merges in order (`FinishAggregatingInOrderTransform`) instead of by buckets
-- (`GroupingAggregatedTransform`). https://github.com/ClickHouse/ClickHouse/issues/136065

DROP TABLE IF EXISTS t_mbm;

CREATE TABLE t_mbm (CounterID UInt32, EventDate Date, URL String) ENGINE = MergeTree ORDER BY (CounterID, EventDate);
INSERT INTO t_mbm SELECT number % 10, toDate('2014-03-17') + (number % 7), 'u' || toString(number % 100) FROM numbers(1000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1;
SET optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1, optimize_read_in_order = 1,
    read_in_order_two_level_merge_threshold = 1000, distributed_aggregation_memory_efficient = 1, max_threads = 16;

SELECT 'merged in order';
SELECT countIf(explain LIKE '%FinishAggregatingInOrderTransform%') > 0, countIf(explain LIKE '%GroupingAggregatedTransform%') = 0
FROM (EXPLAIN PIPELINE SELECT URL, EventDate, max(URL) FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate);

SELECT 'result';
SELECT count(), sum(cityHash64(URL, EventDate, m)) FROM (SELECT URL, EventDate, max(URL) AS m FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate);
SELECT count(), sum(cityHash64(URL, EventDate, m)) FROM (SELECT URL, EventDate, max(URL) AS m FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate)
SETTINGS enable_parallel_replicas = 0;

-- Without `distributed_aggregation_memory_efficient`, memory-bound merging alone makes the replicas produce their results
-- in bucket order, as with query-based parallel replicas.
SELECT 'merged in order without distributed_aggregation_memory_efficient';
SELECT countIf(explain LIKE '%FinishAggregatingInOrderTransform%') > 0, countIf(explain LIKE '%MergingAggregatedTransform%') = 0
FROM (EXPLAIN PIPELINE SELECT URL, EventDate, max(URL) FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate)
SETTINGS distributed_aggregation_memory_efficient = 0;
SELECT count(), sum(cityHash64(URL, EventDate, m)) FROM (SELECT URL, EventDate, max(URL) AS m FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate)
SETTINGS distributed_aggregation_memory_efficient = 0;

SELECT 'without a local plan';
SELECT count(), sum(cityHash64(URL, EventDate, m)) FROM (SELECT URL, EventDate, max(URL) AS m FROM t_mbm WHERE CounterID = 1 GROUP BY URL, EventDate)
SETTINGS parallel_replicas_local_plan = 0;

DROP TABLE t_mbm;
