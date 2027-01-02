-- `EXPLAIN distributed = 1` uses the `pretty` form by default and draws the plans of the remote servers as branches of the plan tree.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET prefer_localhost_replica = 1, enable_parallel_blocks_marshalling = 1, distributed_aggregation_memory_efficient = 1, optimize_aggregation_in_order = 0;

SELECT '-- local and remote shard';
EXPLAIN distributed = 1 SELECT * FROM remote('127.0.0.{1,2}', numbers(10));

SELECT '-- the remote read is the root';
EXPLAIN distributed = 1 SELECT number AS k, count() FROM remote('127.0.0.2', numbers(10)) GROUP BY k;

SELECT '-- two remote shards';
EXPLAIN distributed = 1 SELECT number AS k, count() FROM remote('127.0.0.{2,3}', numbers(10)) GROUP BY k;

SELECT '-- two remote shards, the plan is sent instead of the query';
EXPLAIN distributed = 1 SELECT number AS k, count() FROM remote('127.0.0.{2,3}', numbers(10)) GROUP BY k SETTINGS serialize_query_plan = 1;

SELECT '-- remote over remote';
EXPLAIN distributed = 1, description = 0 SELECT * FROM remote('127.0.0.{2,3}', view(SELECT * FROM remote('127.0.0.{2,3}', numbers(10))));

SELECT '-- details of the remote step';
EXPLAIN distributed = 1, header = 1 SELECT * FROM remote('127.0.0.{2,3}', numbers(10));

DROP TABLE IF EXISTS t_sample;
CREATE TABLE t_sample (k UInt64) ENGINE = MergeTree ORDER BY intHash32(k) SAMPLE BY intHash32(k);
INSERT INTO t_sample SELECT number FROM numbers(10);

-- Without details: the replicas read different samples and answer in any order.
SELECT '-- several replicas of one shard';
EXPLAIN distributed = 1, description = 0, actions = 0
SELECT sum(k) FROM (SELECT k FROM remote('127.0.0.{1|2|3}', currentDatabase(), t_sample))
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_mode = 'sampling_key',
    parallel_replicas_for_non_replicated_merge_tree = 1, prefer_localhost_replica = 0, use_hedged_requests = 0;

DROP TABLE t_sample;

DROP TABLE IF EXISTS t_pr;
CREATE TABLE t_pr (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
INSERT INTO t_pr SELECT number FROM numbers(10);

SET max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1;

-- Without descriptions, which have the addresses of the replicas.
SELECT '-- parallel replicas, the plan is sent';
EXPLAIN distributed = 1, description = 0 SELECT k, count() FROM t_pr GROUP BY k SETTINGS enable_parallel_replicas = 2, parallel_replicas_plan_based = 1;

SELECT '-- parallel replicas, the query is sent';
EXPLAIN distributed = 1, description = 0 SELECT k, count() FROM t_pr GROUP BY k SETTINGS enable_parallel_replicas = 2, parallel_replicas_plan_based = 0;

DROP TABLE t_pr;

DROP TABLE IF EXISTS t_merge_1;
DROP TABLE IF EXISTS t_merge_2;
CREATE TABLE t_merge_1 (id Int64) ENGINE = Memory;
CREATE TABLE t_merge_2 (id Int64) ENGINE = Memory;

SELECT '-- plans of the tables below a root step';
EXPLAIN SELECT * FROM merge(currentDatabase(), '^t_merge_[12]$');

DROP TABLE t_merge_1;
DROP TABLE t_merge_2;

-- The compact form does not draw `Expression` steps. The `Output:` line of a nested plan shows what they calculate,
-- and is printed only when it differs from the columns of the step above it.
SELECT '-- an expression on the remote shards';
EXPLAIN distributed = 1 SELECT number * 2 FROM remote('127.0.0.{2,3}', numbers(10));

SELECT '-- an expression on the remote shards, the plan is sent instead of the query';
EXPLAIN distributed = 1 SELECT number * 2 FROM remote('127.0.0.{2,3}', numbers(10)) SETTINGS serialize_query_plan = 1;

DROP TABLE IF EXISTS t_alias_1;
DROP TABLE IF EXISTS t_alias_2;
CREATE TABLE t_alias_1 (id Int64, k Int64 ALIAS id + 1) ENGINE = Memory;
CREATE TABLE t_alias_2 (id Int64, k Int64 ALIAS id * 2) ENGINE = Memory;

SELECT '-- different expressions in the tables of merge';
EXPLAIN SELECT k FROM merge(currentDatabase(), '^t_alias_[12]$') ORDER BY k;

DROP VIEW IF EXISTS v_sealed;
CREATE VIEW v_sealed SQL SECURITY NONE AS SELECT id + 1 AS id FROM t_alias_1;

SELECT '-- the same expression and name in a view and in the query';
EXPLAIN SELECT id + 1 AS id FROM v_sealed;

DROP VIEW v_sealed;
DROP TABLE t_alias_1;
DROP TABLE t_alias_2;

SELECT '-- the old form';
SET explain_query_plan_default = 'legacy';
EXPLAIN distributed = 1, description = 0 SELECT * FROM remote('127.0.0.{1,2}', numbers(10));
