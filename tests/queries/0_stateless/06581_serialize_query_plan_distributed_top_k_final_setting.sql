-- Tags: no-random-settings, no-random-merge-tree-settings
-- The setting `final` must apply to the shard tables that support `FINAL` also when distributed lazy
-- materialization is enabled: the plan-level distributed read would otherwise return superseded rows.

SET serialize_query_plan = 1;
SET query_plan_optimize_distributed_lazy_materialization = 1;
SET enable_parallel_replicas = 0;
SET prefer_localhost_replica = 0;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS dlm_final_dist;
DROP TABLE IF EXISTS dlm_final;

CREATE TABLE dlm_final (id UInt64, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY id;
CREATE TABLE dlm_final_dist AS dlm_final ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dlm_final);
SYSTEM STOP MERGES dlm_final;
INSERT INTO dlm_final VALUES (1, 1);
INSERT INTO dlm_final VALUES (1, 2);

SELECT '-- final = 1 keeps the classic path, which merges the sorted streams of the shards';
SELECT count() > 0 FROM (EXPLAIN SELECT id FROM dlm_final_dist ORDER BY id LIMIT 10 SETTINGS final = 1) WHERE explain LIKE '%Merge sorted streams%';
SELECT id, version FROM dlm_final_dist ORDER BY id, version LIMIT 10 SETTINGS final = 1;
SELECT '-- explicit FINAL';
SELECT id, version FROM dlm_final_dist FINAL ORDER BY id, version LIMIT 10;
SELECT '-- optimization disabled';
SELECT id, version FROM dlm_final_dist ORDER BY id, version LIMIT 10 SETTINGS final = 1, query_plan_optimize_distributed_lazy_materialization = 0;
SELECT '-- no FINAL';
SELECT id, version FROM dlm_final_dist ORDER BY id, version LIMIT 10;

DROP TABLE dlm_final_dist;
DROP TABLE dlm_final;
