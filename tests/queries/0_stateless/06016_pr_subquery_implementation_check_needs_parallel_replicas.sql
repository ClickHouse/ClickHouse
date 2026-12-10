-- A subquery that sets the other `parallel_replicas_plan_based` is rejected only when both the query and the subquery can
-- read with parallel replicas: not with `max_parallel_replicas = 1` (which with `parallel_replicas_prefer_local_replica`
-- reads locally), not without `cluster_for_parallel_replicas`, and not with parallel replicas disabled.

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT * FROM (SELECT number FROM numbers(1) SETTINGS parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 1, parallel_replicas_prefer_local_replica = 1;

SELECT * FROM (SELECT number FROM numbers(1) SETTINGS parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 3, cluster_for_parallel_replicas = '';

-- The same for a subquery under a query that reads with parallel replicas.
SELECT * FROM (SELECT number FROM numbers(1) SETTINGS max_parallel_replicas = 1, parallel_replicas_prefer_local_replica = 1, parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 3;
-- The automatic mode does not use parallel replicas without `enable_parallel_replicas`.
SELECT * FROM (SELECT number FROM numbers(1) SETTINGS enable_parallel_replicas = 0, parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 3, automatic_parallel_replicas_mode = 1;

-- With `parallel_replicas_prefer_local_replica = 0` one remote replica reads, so the query uses parallel replicas.
SELECT * FROM (SELECT number FROM numbers(1) SETTINGS parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 1, parallel_replicas_prefer_local_replica = 0; -- { serverError INCORRECT_QUERY }

SELECT * FROM (SELECT number FROM numbers(1) SETTINGS parallel_replicas_plan_based = 0)
SETTINGS max_parallel_replicas = 3; -- { serverError INCORRECT_QUERY }
