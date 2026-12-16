-- Tags: no-random-settings, no-random-merge-tree-settings
-- An expression can stay between the limit and the sorting of a plan-level distributed read: a row-dependent one
-- such as `rowNumberInAllBlocks` with an offset, or any projection with `query_plan_push_down_limit = 0`.
-- The shards must still sort and keep their first `limit + offset` rows, as the classic path does,
-- otherwise every row of every shard would be sent to the initiator.

SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
SET serialize_query_plan = 1;
SET prefer_localhost_replica = 0;
SET query_plan_optimize_distributed_lazy_materialization = 1;

DROP TABLE IF EXISTS dlm_expr_dist;
DROP TABLE IF EXISTS dlm_expr;

CREATE TABLE dlm_expr (x UInt64, payload String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dlm_expr_dist AS dlm_expr ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_expr);
INSERT INTO dlm_expr SELECT number, repeat('a', 1024) FROM numbers(1000);

SELECT '-- row-dependent expression with an offset: shard plans sort and limit';
SELECT count() FROM
(
    EXPLAIN distributed = 1
    SELECT payload, rowNumberInAllBlocks() AS n FROM dlm_expr_dist ORDER BY x LIMIT 5 OFFSET 2
)
WHERE explain LIKE '%Limit%' OR explain LIKE '%Sorting%';

SELECT '-- row-dependent expression with an offset: network budget and result';
SELECT x, n, length(payload) FROM
(
    SELECT x, payload, rowNumberInAllBlocks() AS n FROM dlm_expr_dist ORDER BY x LIMIT 5 OFFSET 2
    SETTINGS max_network_bytes = 30000
);

SELECT '-- no limit push down with extremes: shard plans sort and limit';
SELECT count() FROM
(
    EXPLAIN distributed = 1
    SELECT payload FROM dlm_expr_dist ORDER BY x LIMIT 5
    SETTINGS extremes = 1, query_plan_push_down_limit = 0
)
WHERE explain LIKE '%Limit%' OR explain LIKE '%Sorting%';

SELECT '-- no limit push down with extremes: network budget and result';
SELECT x, length(payload) FROM dlm_expr_dist ORDER BY x LIMIT 5
SETTINGS extremes = 1, query_plan_push_down_limit = 0, max_network_bytes = 30000;

DROP TABLE dlm_expr_dist;
DROP TABLE dlm_expr;
