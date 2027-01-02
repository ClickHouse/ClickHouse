-- With plan-based parallel replicas, `ARRAY JOIN` goes to the replicas with the read, so the aggregation above it is
-- split into a partial aggregation on the replicas and a merge on the initiator, as with query-based parallel replicas.

DROP TABLE IF EXISTS t_array_join;

CREATE TABLE t_array_join (k UInt64, labels Array(String)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_array_join SELECT number, if(number % 10 = 0, [], ['bug' || toString(number % 3), 'feature' || toString(number % 2)])
FROM numbers(10000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 1;

-- Every replica aggregates the rows of its own reads, and the initiator merges the partial results.
SELECT trimLeft(explain) AS step FROM (EXPLAIN actions = 0, pretty = 0, description = 0 SELECT arrayJoin(labels) AS l, count() FROM t_array_join GROUP BY l)
WHERE step IN ('MergingAggregated', 'Union', 'Aggregating', 'ArrayJoin');

SELECT 'arrayJoin';
SELECT arrayJoin(labels) AS l, count() FROM t_array_join GROUP BY l ORDER BY l;

SELECT 'ARRAY JOIN with a filter on the element';
SELECT l, count(), sum(k) FROM t_array_join ARRAY JOIN labels AS l WHERE l LIKE 'bug%' GROUP BY l ORDER BY l;

SELECT 'LEFT ARRAY JOIN';
SELECT l, count() FROM t_array_join LEFT ARRAY JOIN labels AS l GROUP BY l ORDER BY l;

SELECT 'filter on the element with IN (subquery)';
SELECT l, count() FROM t_array_join ARRAY JOIN labels AS l WHERE l IN (SELECT 'feature1') GROUP BY l ORDER BY l;

DROP TABLE t_array_join;
