-- One query per check in the fallback decision point (`hasPlanUnsupportedStepForDistributed`):
-- with `distributed_plan_fallback_to_local_execution = 1` (the default) each returns correct
-- results while silently running locally; with the setting disabled the same query throws.
-- The strict-mode setting goes in each query's own SETTINGS clause, never session-wide: a
-- session-wide SET would make the label SELECTs below throw too (a plan with no distributable
-- source legitimately fails the "was distributed" assertion - pinned at the end).
--
-- The stateless-test profile sets `max_rows_to_group_by = 10G` (users.d/limits.yaml), which by
-- itself makes every aggregation fall back; the queries aimed at other checks pin it to 0 so each
-- exercises the path it names. `GLOBAL IN` is deliberately absent: the initiator builds the set
-- and ships its values with the worker tasks, so it distributes and is not a fallback case.

SET enable_parallel_replicas = 0;
-- The distributed plan CI jobs turn off the local fallback, which this test needs.
SET distributed_plan_fallback_to_local_execution = 1;

DROP TABLE IF EXISTS t_fallback;
CREATE TABLE t_fallback (k UInt32, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_fallback SELECT number % 10, number FROM numbers(1000);

DROP TABLE IF EXISTS t_fallback_memory;
CREATE TABLE t_fallback_memory (v UInt64) ENGINE = Memory;
INSERT INTO t_fallback_memory SELECT number FROM numbers(10);

SELECT '-- WITH TOTALS falls back';
SELECT k, sum(v) FROM t_fallback GROUP BY k WITH TOTALS ORDER BY k
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 0, log_comment = '05045_fallback_totals';

SELECT '-- max_rows_to_group_by falls back';
SELECT k, sum(v) FROM t_fallback GROUP BY k ORDER BY k
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 100;

SELECT '-- _part_index read falls back';
SELECT count(), max(_part_index) >= 0 FROM t_fallback
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 0;

SYSTEM FLUSH LOGS query_log;

-- A fallen-back query must not run through the distributed executor: assert the absence of
-- `DistributedPlanLocalExecution` on the query's own entry.
SELECT '-- fallback ran locally:',
    max(ProfileEvents['DistributedPlanLocalExecution']) = 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish'
  AND current_database = currentDatabase() AND log_comment = '05045_fallback_totals'
-- A distributed read of `system.query_log` throws `NO_SUCH_DATA_PART` when a merge replaces the parts it selected.
SETTINGS make_distributed_plan = 0;

SELECT '-- strict mode throws';
SELECT k, sum(v) FROM t_fallback GROUP BY k WITH TOTALS ORDER BY k
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT k, sum(v) FROM t_fallback GROUP BY k ORDER BY k
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 100,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT count(), max(_part_index) >= 0 FROM t_fallback
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

-- Accepted semantics: strict mode asserts "this query WAS distributed", so a plan with no
-- distributable source at all legitimately fails it too. A `Memory` table is such a source: its
-- data lives only on the node holding it, so `ReadFromMemoryStorage` is not serializable and the
-- plan cannot be shipped. `SELECT 1` is no longer an example - `ReadFromSystemOneStep` serializes
-- the single dummy row now, so that plan does ship.
SELECT '-- strict mode also refuses a plan with no distributable source';
SELECT count() FROM t_fallback_memory SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- a plan whose only source is system.one now ships';
SELECT 1 SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0;

DROP TABLE t_fallback;
DROP TABLE t_fallback_memory;

SELECT '-- a read of a temporary table falls back';
CREATE TEMPORARY TABLE t_fallback_temporary (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_fallback_temporary SELECT number FROM numbers(1000);
SELECT count(), sum(v) FROM t_fallback_temporary
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT count(), sum(v) FROM t_fallback_temporary
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0, log_comment = '05045_strict_temporary'; -- { serverError SUPPORT_IS_DISABLED }
DROP TEMPORARY TABLE t_fallback_temporary;

SELECT '-- a read through mergeTreeProjection falls back';
CREATE TABLE t_fallback_projection (k UInt64, v UInt64, PROJECTION p (SELECT v, k, _part_offset ORDER BY v)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_fallback_projection SELECT number, number FROM numbers(1000);
SELECT count(), sum(v), max(_parent_part_offset) < 1000 FROM mergeTreeProjection(currentDatabase(), t_fallback_projection, p)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SELECT count(), sum(v), max(_parent_part_offset) < 1000 FROM mergeTreeProjection(currentDatabase(), t_fallback_projection, p)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0,
    distributed_plan_fallback_to_local_execution = 0, log_comment = '05045_strict_projection'; -- { serverError SUPPORT_IS_DISABLED }
DROP TABLE t_fallback_projection;

SYSTEM FLUSH LOGS query_log;
SELECT '-- the strict-mode refusals are the table-resolution check';
SELECT log_comment, exception LIKE '%its name does not resolve to the table being read%'
FROM system.query_log
WHERE event_date >= yesterday() AND type != 'QueryStart'
  AND current_database = currentDatabase() AND log_comment IN ('05045_strict_temporary', '05045_strict_projection')
ORDER BY log_comment
SETTINGS make_distributed_plan = 0;
