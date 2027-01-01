-- Tags: no-parallel, no-fasttest
-- ^ failpoint

SET explain_query_plan_default = 'legacy';
-- The test describes the query-based parallel replicas: plan-based ships the filter inside the plan
-- and does not reject the combination.
SET parallel_replicas_plan_based = 0;

DROP TABLE IF EXISTS atf_p;
-- Pin index_granularity so EXPLAIN ... distributed=1 reports a stable granule count;
-- random index_granularity splits the 10 rows into >1 granule and breaks the reference.
CREATE TABLE atf_p (x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO atf_p SELECT number FROM numbers(10);

-- The failpoint disables cancellation of unused replicas after all ranges
-- are assigned, so every replica's contribution lands on the initiator and any
-- missing-filter regression is deterministic regardless of timing.

-- `additional_table_filters` keys are resolved against the initiator's session current
-- database, so they cannot be reliably matched on parallel-replica followers (the
-- rewritten query qualifies the table and the follower's current database differs).
-- On the legacy AST-forwarding path the analyzer rejects the combination instead of
-- silently dropping the filter.
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 2,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 1,
    serialize_query_plan = 0; -- { serverError SUPPORT_IS_DISABLED }

-- With `enable_parallel_replicas = 1` (best-effort) parallel replicas is silently
-- disabled and the query runs locally with the filter applied.
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 1,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 1,
    serialize_query_plan = 0;

-- With `serialize_query_plan = 1` the initiator puts the additional filter into the
-- read of the plan which it ships, so the follower never
-- re-resolves the setting and the combination works.
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 2,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 1,
    serialize_query_plan = 1;

-- Without a local plan the followers get the query text also with `serialize_query_plan = 1`.
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 2,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 0,
    serialize_query_plan = 1; -- { serverError SUPPORT_IS_DISABLED }

-- A leaf timeout that is stricter than the timeout of the query turns the local plan off.
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 2,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 1,
    max_execution_time = 0,
    max_execution_time_leaf = 30,
    serialize_query_plan = 1; -- { serverError SUPPORT_IS_DISABLED }

-- Verify the additional filter is present in the serialized plan shipped to followers.
-- Pinned to the query-based implementation: this asserts the exact plan text, and
-- `parallel_replicas_plan_based` builds a differently shaped (but equally filtered) fragment. The
-- queries above, which check that the filter is actually applied, run on the default implementation.
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;
EXPLAIN PLAN actions = 1, distributed = 1
SELECT count() FROM atf_p SETTINGS additional_table_filters = {'atf_p': 'x <= 2'},
    enable_parallel_replicas = 2,
    automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    query_plan_remove_unused_columns = 1,
    parallel_replicas_local_plan = 1,
    serialize_query_plan = 1,
    distributed_aggregation_memory_efficient = 1, -- pin (randomized in CI): `MergingAggregated` prints its mode only when it is set
    parallel_replicas_plan_based = 0;

SYSTEM DISABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;
DROP TABLE atf_p;
