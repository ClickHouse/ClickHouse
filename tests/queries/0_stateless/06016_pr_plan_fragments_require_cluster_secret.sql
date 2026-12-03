-- A replica accepts a plan fragment of parallel replicas only from a server of a cluster with a `secret`, so the
-- initiator of plan-based parallel replicas refuses a cluster without one before it sends anything.

DROP TABLE IF EXISTS t_pr_secret;
CREATE TABLE t_pr_secret (key UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_pr_secret SELECT number FROM numbers(1000);

SET enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    parallel_replicas_local_plan = 1, parallel_replicas_plan_based = 1;
-- Automatic parallel replicas could run the query on this node alone, sending no plan fragment.
SET automatic_parallel_replicas_mode = 0;

-- A cluster of two replicas without a `secret`.
SELECT sum(key) FROM t_pr_secret
SETTINGS cluster_for_parallel_replicas = 'test_cluster_two_replicas_different_databases'; -- { serverError ACCESS_DENIED }

-- A cluster with a `secret`.
SELECT sum(key) FROM t_pr_secret
SETTINGS cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

DROP TABLE t_pr_secret;
