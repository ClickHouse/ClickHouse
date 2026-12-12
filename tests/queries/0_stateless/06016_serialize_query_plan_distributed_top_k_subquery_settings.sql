-- Tags: no-random-settings, no-random-merge-tree-settings
-- When only a subquery enables `serialize_query_plan`, the plan-level distributed read is created with the
-- settings of the subquery, and the sorting and the limit must still be pushed to the shards using these settings,
-- otherwise every row of every shard would be sent to the initiator.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS dlm_subq_dist;
DROP TABLE IF EXISTS dlm_subq;

CREATE TABLE dlm_subq (x UInt64, payload String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dlm_subq_dist AS dlm_subq ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_subq);
INSERT INTO dlm_subq SELECT number, repeat('a', 1024) FROM numbers(1000);

SELECT '-- shard plans sort and limit';
SELECT count() FROM
(
    EXPLAIN distributed = 1
    SELECT * FROM
    (
        SELECT payload FROM dlm_subq_dist ORDER BY x LIMIT 5
        SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1, prefer_localhost_replica = 0
    )
    SETTINGS serialize_query_plan = 0
)
WHERE explain LIKE '%Limit%' OR explain LIKE '%Sorting%';

SELECT '-- network budget';
SELECT count() FROM
(
    SELECT payload FROM dlm_subq_dist ORDER BY x LIMIT 5
    SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1, prefer_localhost_replica = 0
)
SETTINGS serialize_query_plan = 0, max_network_bytes = 30000;

SELECT x FROM
(
    SELECT x, payload FROM dlm_subq_dist ORDER BY x DESC LIMIT 3
    SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1, prefer_localhost_replica = 0
)
ORDER BY x DESC
SETTINGS serialize_query_plan = 0, max_network_bytes = 30000;

DROP TABLE dlm_subq_dist;
DROP TABLE dlm_subq;
