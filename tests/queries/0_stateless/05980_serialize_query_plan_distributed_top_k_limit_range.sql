-- Tags: no-random-settings, no-random-merge-tree-settings
-- The plan-level distributed read of distributed lazy materialization sorts on the shards only under a `LimitStep`.
-- `LIMIT ... AFTER`, `LIMIT ... UNTIL` and a fractional limit or offset produce other steps, so they keep the
-- classic path, which sorts on each shard and merges the sorted streams on the initiator.

SET serialize_query_plan = 1;
SET query_plan_optimize_distributed_lazy_materialization = 1;
SET distributed_push_down_limit = 1;
SET enable_parallel_replicas = 0;
SET prefer_localhost_replica = 0;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS dlm_range_dist;
DROP TABLE IF EXISTS dlm_range;

CREATE TABLE dlm_range (x UInt64, payload String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dlm_range_dist AS dlm_range ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_range);
INSERT INTO dlm_range SELECT number, toString(number) FROM numbers(100);

-- The classic path merges the sorted streams of the shards, which the plan-level read does not.
SELECT '-- LIMIT AFTER';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3 AFTER x >= 10) WHERE explain LIKE '%Merge sorted streams%';
SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3 AFTER x >= 10;

SELECT '-- LIMIT UNTIL';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3 UNTIL x >= 1) WHERE explain LIKE '%Merge sorted streams%';
SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3 UNTIL x >= 1;

SELECT '-- Fractional LIMIT';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 0.01) WHERE explain LIKE '%Merge sorted streams%';
SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 0.01;

SELECT '-- Fractional OFFSET';
SELECT count() > 0 FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 2 OFFSET 0.01) WHERE explain LIKE '%Merge sorted streams%';
SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 2 OFFSET 0.01;

SELECT '-- A plain LIMIT uses the plan-level read';
SELECT count() FROM (EXPLAIN distributed = 1 SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3) WHERE explain LIKE '%Merge sorted streams%';
SELECT payload FROM dlm_range_dist ORDER BY x LIMIT 3;

DROP TABLE dlm_range_dist;
DROP TABLE dlm_range;
