-- Tags: no-replicated-database
-- Tag no-replicated-database: the second half reads through the two-replica cluster
-- `test_cluster_one_shard_two_replicas`, while a Replicated database test runs on its own cluster.
--
-- `removeDelayedMaterializingCTEsStepIf` (src/Processors/QueryPlan/MaterializingCTEStep.cpp) strips the
-- safety-net `DelayedMaterializingCTEsStep` nodes that `addBuildSubqueriesForMaterializedCTEsIfNeeded`
-- plants, but only those that own nothing outside the CTE set it is handed
-- (MaterializingCTEStep.h:136-141). Both decisions are exercised below.
--
-- Expected behaviour (docs/en/sql-reference/statements/select/with.md, "Materialized CTE"): a
-- MATERIALIZED CTE is evaluated once and every reference reads that one result, no matter which plan
-- ends up owning the materialization. So every query below must return the plain set-arithmetic answer.

SET enable_materialized_cte = 1;

DROP TABLE IF EXISTS u_06283;
DROP VIEW IF EXISTS v_06283;
DROP TABLE IF EXISTS t_06283;

CREATE TABLE u_06283 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO u_06283 SELECT number FROM numbers(8);

-- A MATERIALIZED CTE defined inside a view. A `Merge` table that reads the view plans the view as one
-- of its children, and that child plan keeps its own safety-net step: the outer query cannot see
-- `inner_06283`, so nothing above the child would materialize it. Two references keep it materialized.
CREATE VIEW v_06283 AS
    WITH inner_06283 AS MATERIALIZED (SELECT number AS k FROM numbers(6))
    SELECT k FROM inner_06283 WHERE k NOT IN (SELECT k + 6 FROM inner_06283);

-- The outer query has a materialized CTE of its own, so `ReadFromMerge` hands a non-empty CTE set to
-- `removeDelayedMaterializingCTEsStepFor`, which then walks the child plan, finds the view's step and
-- keeps it because `outer_06283` is not what that step owns.
-- u_06283 and the view both yield k in {0, 2, 4} here, so 3 + 3 = 6.
WITH outer_06283 AS MATERIALIZED (SELECT number * 2 AS k FROM numbers(3))
SELECT count() FROM merge(currentDatabase(), '^(u_06283|v_06283)$')
WHERE k IN (SELECT k FROM outer_06283) AND k NOT IN (SELECT k + 1 FROM outer_06283);

-- The view alone, for the value the `Merge` read above folds into its count: 6 rows, 0..5.
SELECT count(), min(k), max(k) FROM v_06283;

CREATE TABLE t_06283 (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06283 SELECT number FROM numbers(64);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_prefer_local_replica = 1,
    automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0,
    parallel_replicas_min_number_of_rows_per_replica = 1, serialize_query_plan = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_two_replicas';

-- The local plan of a parallel replicas read is the one plan whose root can still be a
-- `DelayedMaterializingCTEsStep`: the Planner adds it last. The replicas read the CTE from its
-- temporary table by name, so the initiator strips the root step and lets the outer plan gate the
-- writer. k in {0, 4, 8, 12, 16}, none of which is in {1, 5, 9, 13, 17}, so 5.
WITH c_06283 AS MATERIALIZED (SELECT number * 4 AS k FROM numbers(5))
SELECT count() FROM t_06283
WHERE k IN (SELECT k FROM c_06283) AND k NOT IN (SELECT k + 1 FROM c_06283);

-- Two dependency levels stack two root-level safety-net steps, which the same loop strips one after
-- the other. d_06283 is {2, 6, 10, 14, 18} and none of those is in {3, 7, 11, 15, 19}, so 5 again.
WITH c_06283 AS MATERIALIZED (SELECT number * 4 AS k FROM numbers(5)),
     d_06283 AS MATERIALIZED (SELECT k + 2 AS k FROM c_06283 WHERE k NOT IN (SELECT k + 1 FROM c_06283))
SELECT count() FROM t_06283
WHERE k IN (SELECT k FROM d_06283) AND k NOT IN (SELECT k + 1 FROM d_06283);

-- The same read without parallel replicas, to show the answer does not depend on who owns the CTE.
WITH c_06283 AS MATERIALIZED (SELECT number * 4 AS k FROM numbers(5))
SELECT count() FROM t_06283
WHERE k IN (SELECT k FROM c_06283) AND k NOT IN (SELECT k + 1 FROM c_06283)
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_06283;
DROP VIEW v_06283;
DROP TABLE u_06283;
