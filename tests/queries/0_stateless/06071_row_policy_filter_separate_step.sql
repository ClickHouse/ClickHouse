-- A row policy that is not applied by the reading step itself is applied by a filter step of its own type. The
-- conditions of the query are not merged into it and are not evaluated on the rows it rejects, even when they are
-- also selected (then the merged filter would compute them for all rows).

SET query_plan_merge_filters = 1;

DROP TABLE IF EXISTS t_log;

CREATE TABLE t_log (a UInt64, visible UInt8) ENGINE = Log;
INSERT INTO t_log SELECT number, number < 5 FROM numbers(10);

DROP ROW POLICY IF EXISTS p ON t_log;
CREATE ROW POLICY p ON t_log USING visible TO ALL;

SELECT count() FROM t_log WHERE throwIf(a = 9, 'hidden row') = 0;
SELECT count() FROM t_log WHERE throwIf(a = 9, 'hidden row') = 0 AND throwIf(a = 8, 'hidden row') = 0;
SELECT count() FROM t_log WHERE throwIf(a = 9, 'hidden row') = 0 AND throwIf(a = 8, 'hidden row') = 0 AND throwIf(a = 7, 'hidden row') = 0;
SELECT count(), sum(x) FROM t_log WHERE (throwIf(a = 9, 'hidden row') AS x) = 0;
SELECT count(), sum(x) FROM t_log WHERE (throwIf(a = 9, 'hidden row') AS x) = 0 SETTINGS enable_analyzer = 0;
SELECT a FROM t_log WHERE a > 2 AND throwIf(a = 9, 'hidden row') = 0 ORDER BY a;

-- The policy is not shipped in a serialized query plan, whose executing server could merge it: the shard gets the query.
SELECT count(), sum(x) FROM cluster('test_shard_localhost', currentDatabase(), t_log) WHERE (throwIf(a = 9, 'hidden row') AS x) = 0
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT count() FROM cluster('test_shard_localhost', currentDatabase(), t_log) WHERE throwIf(a = 9, 'hidden row') = 0 AND throwIf(a = 8, 'hidden row') = 0
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
-- Also when only the plan of a set from a subquery has it.
SELECT count() FROM cluster('test_shard_localhost', system, one) WHERE toUInt64(1) IN (SELECT a FROM t_log)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;
SELECT count() FROM cluster('test_shard_localhost', system, one) WHERE toUInt64(9) IN (SELECT a FROM t_log WHERE throwIf(a = 9, 'hidden row') = 0)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

-- The conditions copied below the policy do not reduce the rows of the other conditions of the filter above, when
-- they must not be evaluated on fewer rows: `sleepEachRow` gets the five rows of the policy and throws.
SELECT count() FROM t_log WHERE sleepEachRow(0.001) = 0 AND a > 2
    SETTINGS max_threads = 1, query_plan_merge_filters = 0, function_sleep_max_microseconds_per_block = 3000; -- { serverError TOO_SLOW }
SELECT count() FROM t_log WHERE sleepEachRow(0.001) = 0 AND a > 2
    SETTINGS max_threads = 1, function_sleep_max_microseconds_per_block = 3000; -- { serverError TOO_SLOW }

DROP ROW POLICY p ON t_log;

-- A policy that depends on the position of a row in its block decides differently if other rows are removed before it:
-- nothing is pushed below it, and a PREWHERE that would run before it is applied after it.
SELECT 'Block-dependent policy';
DROP ROW POLICY IF EXISTS p_block ON t_log;
CREATE ROW POLICY p_block ON t_log USING rowNumberInBlock() % 2 = 0 TO ALL;
SELECT a FROM t_log WHERE a > 2 ORDER BY a SETTINGS max_threads = 1;
SELECT a FROM t_log WHERE a > 2 ORDER BY a SETTINGS max_threads = 1, enable_analyzer = 0;
DROP ROW POLICY p_block ON t_log;

-- `sleepEachRow` throws depending on the number of rows in its block, so the policy must see the whole block.
SELECT 'Policy with side effects';
DROP ROW POLICY IF EXISTS p_sleep ON t_log;
CREATE ROW POLICY p_sleep ON t_log USING sleepEachRow(0.001) = 0 TO ALL;
SELECT count() FROM t_log WHERE a > 7 SETTINGS max_threads = 1, function_sleep_max_microseconds_per_block = 3000; -- { serverError TOO_SLOW }
DROP ROW POLICY p_sleep ON t_log;

-- A policy that throws for some rows must see them all: a condition evaluated before it would let the query succeed,
-- and varying the condition would tell which rows the policy throws for.
SELECT 'Policy that can throw';
DROP ROW POLICY IF EXISTS p_throw ON t_log;
CREATE ROW POLICY p_throw ON t_log USING intDiv(10, toInt64(a) - 9) >= 0 TO ALL;
SELECT count() FROM t_log WHERE a < 5; -- { serverError ILLEGAL_DIVISION }
DROP ROW POLICY p_throw ON t_log;
DROP TABLE t_log;

-- A policy on a `MergeTree` table that the read does not apply (it uses an `ALIAS` column) stays on the initiator with
-- parallel replicas.
DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (a UInt64, v UInt8, va UInt8 ALIAS v) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias SELECT number, number < 5 FROM numbers(10);
DROP ROW POLICY IF EXISTS p_alias ON t_alias;
CREATE ROW POLICY p_alias ON t_alias USING va TO ALL;
SELECT count() FROM t_alias WHERE throwIf(a = 9, 'hidden row') = 0
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 1, serialize_query_plan = 1;
DROP ROW POLICY p_alias ON t_alias;
DROP TABLE t_alias;

DROP TABLE IF EXISTS t_merge;
DROP TABLE IF EXISTS t_memory;
CREATE TABLE t_memory (a UInt64, visible UInt8 DEFAULT 1) ENGINE = Memory;
INSERT INTO t_memory SELECT number, 1 FROM numbers(10);
CREATE TABLE t_merge (a UInt64, visible UInt8 DEFAULT 1) ENGINE = Merge(currentDatabase(), '^t_memory$');
DROP ROW POLICY IF EXISTS p_block ON t_memory;
CREATE ROW POLICY p_block ON t_memory USING visible AND rowNumberInBlock() % 2 = 0 TO ALL;
SELECT a FROM t_memory WHERE a > 2 ORDER BY a SETTINGS max_threads = 1;
SELECT a FROM t_memory PREWHERE a > 2 ORDER BY a SETTINGS max_threads = 1;
SELECT a FROM t_merge PREWHERE a > 2 ORDER BY a SETTINGS max_threads = 1;
DROP ROW POLICY p_block ON t_memory;
DROP ROW POLICY IF EXISTS p_throw ON t_memory;
CREATE ROW POLICY p_throw ON t_memory USING visible AND intDiv(10, toInt64(a) - 9) >= 0 TO ALL;
SELECT count() FROM t_memory PREWHERE a < 5; -- { serverError ILLEGAL_DIVISION }
SELECT count() FROM t_merge PREWHERE a < 5; -- { serverError ILLEGAL_DIVISION }
DROP ROW POLICY p_throw ON t_memory;
DROP TABLE t_merge;
DROP TABLE t_memory;
