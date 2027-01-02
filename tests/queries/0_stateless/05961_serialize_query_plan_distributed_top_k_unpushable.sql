-- Tags: no-random-settings, no-random-merge-tree-settings
-- The plan-level distributed read of distributed lazy materialization pushes to the shards only expressions,
-- filters with literal `IN` sets, and a limit over a sorting. `SHUFFLE LIMIT` and a filter by `IN` over a
-- subquery (also inside a lambda) keep the classic path, which reduces the rows on each shard: otherwise every
-- row of every shard would be sent to the initiator.

SET serialize_query_plan = 1;
SET query_plan_optimize_distributed_lazy_materialization = 1;
SET distributed_push_down_limit = 1;
SET enable_parallel_replicas = 0;
SET allow_experimental_shuffle_query = 1;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS dlm_unp_dist;
DROP TABLE IF EXISTS dlm_unp;

CREATE TABLE dlm_unp (x UInt64, arr Array(UInt64), payload String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dlm_unp_dist AS dlm_unp ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_unp);
INSERT INTO dlm_unp SELECT number, [number], repeat('a', 1024) FROM numbers(1000);

-- The classic path merges the streams of the shards, which the plan-level read does not.
SELECT '-- SHUFFLE LIMIT';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_unp_dist SHUFFLE LIMIT 5) WHERE explain LIKE '%Union%';
SELECT count() FROM (SELECT payload FROM dlm_unp_dist SHUFFLE LIMIT 5 SETTINGS max_network_bytes = 30000);

SELECT '-- IN over a subquery';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_unp_dist WHERE x IN (SELECT number FROM numbers(500)) ORDER BY x LIMIT 5) WHERE explain LIKE '%Union%';
SELECT x FROM dlm_unp_dist WHERE x IN (SELECT number FROM numbers(500)) ORDER BY x DESC LIMIT 5 SETTINGS max_network_bytes = 30000;

SELECT '-- IN over a subquery in a lambda';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_unp_dist WHERE arrayExists(v -> v IN (SELECT number FROM numbers(500)), arr) ORDER BY x LIMIT 5) WHERE explain LIKE '%Union%';
SELECT x FROM dlm_unp_dist WHERE arrayExists(v -> v IN (SELECT number FROM numbers(500)), arr) ORDER BY x DESC LIMIT 5 SETTINGS max_network_bytes = 30000;

SELECT '-- A literal IN set is pushed to the shards';
SELECT count() FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_unp_dist WHERE x IN (1, 2, 3) ORDER BY x LIMIT 5) WHERE explain LIKE '%Union%';
SELECT x FROM dlm_unp_dist WHERE x IN (1, 2, 3) ORDER BY x LIMIT 5;

DROP TABLE dlm_unp_dist;
DROP TABLE dlm_unp;
