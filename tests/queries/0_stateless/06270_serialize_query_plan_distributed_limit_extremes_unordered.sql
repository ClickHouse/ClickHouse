-- Tags: no-random-settings, no-random-merge-tree-settings
-- With `extremes = 1` and `query_plan_push_down_limit = 0`, an `Extremes` step stays between the limit and
-- the remote read of a plan-level distributed read without `ORDER BY`. The shards must still keep their
-- first `limit + offset` rows, as the classic path does, otherwise every row of every shard would be sent
-- to the initiator.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET serialize_query_plan = 1;
SET prefer_localhost_replica = 0;
SET query_plan_optimize_distributed_lazy_materialization = 1;

DROP TABLE IF EXISTS dlm_unordered_dist;
DROP TABLE IF EXISTS dlm_unordered;

CREATE TABLE dlm_unordered (x UInt64, payload String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dlm_unordered_dist AS dlm_unordered ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_unordered);
INSERT INTO dlm_unordered SELECT number, repeat('a', 1024) FROM numbers(1000);

SELECT '-- shard plans limit';
SELECT count() FROM
(
    EXPLAIN distributed = 1
    SELECT payload FROM dlm_unordered_dist LIMIT 5
    SETTINGS extremes = 1, query_plan_push_down_limit = 0
)
WHERE explain LIKE '%Limit%';

SELECT '-- network budget and result';
SELECT count(), sum(length(payload)) FROM
(
    SELECT payload FROM dlm_unordered_dist LIMIT 5 OFFSET 2
    SETTINGS extremes = 1, query_plan_push_down_limit = 0, max_network_bytes = 30000
);

SELECT payload FROM dlm_unordered_dist LIMIT 5
SETTINGS extremes = 1, query_plan_push_down_limit = 0, max_network_bytes = 30000
FORMAT Null;

DROP TABLE dlm_unordered_dist;
DROP TABLE dlm_unordered;
