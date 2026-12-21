-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

SET explain_query_plan_default = 'legacy';
CREATE TABLE test
(
  a UInt64,
  b UInt64
)
ENGINE = MergeTree
ORDER BY (a, b);

INSERT INTO test SELECT number, number FROM numbers_mt(1e6);

SELECT trimBoth(replaceRegexpAll(explain, '__table1.', ''))
FROM
(
  EXPLAIN actions = 1
  SELECT count(*)
  FROM test
  GROUP BY
      b,
      a
  SETTINGS optimize_aggregation_in_order = 1, enable_parallel_replicas = 0
)
WHERE explain LIKE '%Order%';

-- With parallel replicas, the replicas aggregate in order as well, and the initiator merges their results in order
-- (memory-bound merging): the first line is its `MergingAggregated`, the rest is the local replica's plan.
SELECT '-- parallel replicas';
SELECT trimBoth(replaceRegexpAll(explain, '__table1.', ''))
FROM
(
  EXPLAIN actions = 1
  SELECT count(*)
  FROM test
  GROUP BY
      b,
      a
  SETTINGS optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1,
      enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
      parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, automatic_parallel_replicas_mode = 0,
      parallel_replicas_min_number_of_rows_per_replica = 0
)
WHERE explain LIKE '%Order%';
