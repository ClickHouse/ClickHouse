-- https://github.com/ClickHouse/ClickHouse/issues/131974
-- GROUP BY ROLLUP / CUBE over an empty input must still produce the grand-total row,
-- like the equivalent GROUPING SETS query does (aggregation over the empty set).

DROP TABLE IF EXISTS t_empty_rollup;
DROP TABLE IF EXISTS t_empty_rollup_nonull;
CREATE TABLE t_empty_rollup (id Int32, c0 Nullable(Int32)) ENGINE = Memory;
CREATE TABLE t_empty_rollup_nonull (id Int32, c0 Int32) ENGINE = Memory;

-- Grand-total row only: c0 = NULL, grouping = 1, count() = 0.
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY ROLLUP(c0);
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY CUBE(c0);
SELECT count() FROM (SELECT c0, count() AS n FROM t_empty_rollup GROUP BY ROLLUP(c0));
SELECT count() FROM (SELECT c0, count() AS n FROM t_empty_rollup GROUP BY GROUPING SETS ((c0), ()));

-- Same over a non-Nullable key: the emitted row carries the key default value 0.
SELECT c0, grouping(c0), count() FROM t_empty_rollup_nonull GROUP BY ROLLUP(c0);
SELECT c0, grouping(c0), count() FROM t_empty_rollup_nonull GROUP BY CUBE(c0);

-- NULL keys (group_by_use_nulls) over Nullable and non-Nullable key types.
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY ROLLUP(c0) SETTINGS group_by_use_nulls = 1;
SELECT c0, grouping(c0), count() FROM t_empty_rollup_nonull GROUP BY ROLLUP(c0) SETTINGS group_by_use_nulls = 1;

-- ROLLUP over an empty Distributed table (two shards pointing at the local server).
SELECT c0, grouping(c0), count() FROM remote('127.0.0.{1,2}', currentDatabase(), 't_empty_rollup') GROUP BY ROLLUP(c0);

-- With empty_result_for_aggregation_by_empty_set = 1 the empty grouping set produces no
-- row either, and ROLLUP/CUBE must match: no grand-total row.
SET empty_result_for_aggregation_by_empty_set = 1;
SELECT 'no rows expected' AS marker;
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY ROLLUP(c0);
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY CUBE(c0);
SELECT count() FROM (SELECT c0, count() AS n FROM t_empty_rollup GROUP BY GROUPING SETS ((c0), ()));
SET empty_result_for_aggregation_by_empty_set = 0;

-- WITH TOTALS adds its own row on top of the grand-total row of the main result.
SELECT 'x', count() FROM t_empty_rollup GROUP BY ROLLUP(c0) WITH TOTALS;

-- Sanity check: non-empty input output is unchanged (finest level + grand total).
INSERT INTO t_empty_rollup VALUES (1, 10), (2, 20), (3, NULL);
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY ROLLUP(c0) ORDER BY grouping(c0), c0 NULLS FIRST;
SELECT c0, grouping(c0), count() FROM t_empty_rollup GROUP BY CUBE(c0) ORDER BY grouping(c0), c0 NULLS FIRST;

DROP TABLE t_empty_rollup;
DROP TABLE t_empty_rollup_nonull;

-- Regression: in-order aggregation produces a zero-row chunk, the grand-total row
-- must still be emitted (k takes its default 0).
DROP TABLE IF EXISTS t_in_order;
CREATE TABLE t_in_order (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_in_order VALUES (1, 1);
SELECT k, grouping(k), count() FROM t_in_order WHERE v > 10 GROUP BY ROLLUP(k) SETTINGS optimize_aggregation_in_order = 1;
SELECT k, grouping(k), count() FROM t_in_order WHERE v > 10 GROUP BY CUBE(k) SETTINGS optimize_aggregation_in_order = 1;
DROP TABLE t_in_order;

-- Regression: enum keys must read back the smallest member, not value 0.
DROP TABLE IF EXISTS t_rollup_enum;
CREATE TABLE t_rollup_enum (k Enum8('a' = 1)) ENGINE = Memory;
SELECT k, count() FROM t_rollup_enum GROUP BY ROLLUP(k);
SELECT k, count() FROM t_rollup_enum GROUP BY CUBE(k);
DROP TABLE t_rollup_enum;

-- Regression: serialized distributed plans must honor empty_result_for_aggregation_by_empty_set.
-- The pins mirror 04901: a distributed aggregation cannot enforce a global max_rows_to_group_by,
-- and stable statistics/bucket counts keep the plan shape deterministic.
DROP TABLE IF EXISTS t_dist_empty;
CREATE TABLE t_dist_empty (k UInt64) ENGINE = MergeTree ORDER BY k;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
SET enable_parallel_replicas = 0, distributed_plan_default_shuffle_join_bucket_count = 3,
    distributed_plan_default_reader_bucket_count = 3;
SELECT k, count() FROM t_dist_empty GROUP BY ROLLUP(k)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
         distributed_plan_fallback_to_local_execution = 0,
         empty_result_for_aggregation_by_empty_set = 1;
SELECT k, count() FROM t_dist_empty GROUP BY CUBE(k)
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
         distributed_plan_fallback_to_local_execution = 0,
         empty_result_for_aggregation_by_empty_set = 1;

-- The constant keys of a serialized plan ride with the Rollup/Cube steps: the deserialized
-- transform synthesizes the same constant-key level and grand total as a locally built one.
SELECT grouping('k'), count() FROM t_dist_empty GROUP BY ROLLUP('k') ORDER BY ALL
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1,
         distributed_plan_fallback_to_local_execution = 0,
         empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

-- A Variant constant key serializes through its column path, like any other key.
CREATE TABLE t_variant_key (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_variant_key VALUES (1);
SELECT count() FROM t_variant_key
GROUP BY ROLLUP(CAST(toUInt64(1), 'Variant(UInt64, String)')) ORDER BY ALL
SETTINGS allow_suspicious_types_in_group_by = 1,
         make_distributed_plan = 1, distributed_plan_execute_locally = 1,
         distributed_plan_fallback_to_local_execution = 0;
DROP TABLE t_variant_key;
DROP TABLE t_dist_empty;

-- Regression: constant-only grouping keys honor the constant-keys suppression setting.
SELECT count() FROM
(
    SELECT count() FROM numbers(0) GROUP BY ROLLUP('constant')
    SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 1
);

-- With the suppression off, the constant-key level keeps its zero-count row next to the
-- grand total, exactly like the equivalent GROUPING SETS query.
SELECT count() FROM
(
    SELECT count() FROM numbers(0) GROUP BY ROLLUP('constant')
    SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0
);

-- A mixed key list synthesizes the constant-only subtotal and the grand total.
SELECT count() FROM
(
    SELECT count() FROM numbers(0) GROUP BY ROLLUP('constant', number)
    SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 1
);

-- The constant-key grouping set and the grand total, against the GROUPING SETS equivalent.
SELECT grouping('k'), count() FROM numbers(0) GROUP BY ROLLUP('k') ORDER BY ALL
SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), count() FROM numbers(0) GROUP BY CUBE('k') ORDER BY ALL
SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), count() FROM numbers(0) GROUP BY GROUPING SETS (('k'), ()) ORDER BY ALL
SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

-- Without aggregate functions the planner keeps constant keys for GROUPING SETS as well
-- (see `AggregateFunctionOfGroupByKeysPass`), so the empty-set row of the GROUPING SETS query
-- is reported, while the modifier produces no rows over an empty input: its only non-keyless
-- sets are made of constants, which the constant-keys suppression suppresses together with the
-- grand total (see `addCubeOrRollupStepIfNeeded`).
SELECT grouping('k') FROM numbers(0) GROUP BY ROLLUP('k');
SELECT grouping('k') FROM numbers(0) GROUP BY CUBE('k');
SELECT grouping('k') FROM numbers(0) GROUP BY GROUPING SETS (('k'), ());

-- The constant-only subtotal of a mixed key list.
SELECT grouping('k'), grouping(number), count() FROM numbers(0) GROUP BY ROLLUP('k', number) ORDER BY ALL
SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), grouping(number), count() FROM numbers(0) GROUP BY GROUPING SETS (('k', number), ('k'), ()) ORDER BY ALL
SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

-- The old analyzer removes every constant GROUP BY key before the modifier step: all the
-- grouping sets then aggregate without keys, and the keyless row is reported once per set,
-- like the GROUPING SETS equivalent reports one row per set.
SELECT grouping('k'), count() FROM numbers(0) GROUP BY ROLLUP('k') ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), count() FROM numbers(0) GROUP BY CUBE('k') ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), count() FROM numbers(0) GROUP BY GROUPING SETS (('k'), ()) ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

-- The same on a non-empty input, and with two constant keys.
SELECT grouping('k'), count() FROM numbers(3) GROUP BY ROLLUP('k') ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k'), count() FROM numbers(3) GROUP BY GROUPING SETS (('k'), ()) ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k', 'j'), count() FROM numbers(0) GROUP BY CUBE('k', 'j') ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT grouping('k', 'j'), count() FROM numbers(0) GROUP BY GROUPING SETS (('k', 'j'), ('k'), ('j'), ()) ORDER BY ALL
SETTINGS enable_analyzer = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

-- Regression: a modifier without GROUP BY keys (GROUP BY ALL expands to none next to aggregate
-- functions only) reports its keyless row once and finishes. It used to emit the row without end.
SELECT count() FROM (SELECT count() FROM numbers(10) GROUP BY ALL WITH ROLLUP);
SELECT count() FROM (SELECT count() FROM numbers(10) GROUP BY ALL WITH CUBE);

-- The aggregation overflow row (`max_rows_to_group_by` with `group_by_overflow_mode = 'any'`)
-- only enables the overflow bucket: no group of an empty input can overflow, so the grand-total
-- row must not depend on whether the bucket is enabled, and WITH TOTALS adds its totals row as
-- for the levels of a non-empty input. A non-binding group limit must not change the result
-- (the GROUPING SETS equivalent cannot be probed here: WITH TOTALS is not supported with it).
SELECT count() FROM
(
    SELECT number, count() FROM numbers(0) GROUP BY ROLLUP(number) WITH TOTALS
    SETTINGS max_rows_to_group_by = 0, group_by_overflow_mode = 'any', totals_mode = 'before_having'
);
SELECT count() FROM
(
    SELECT number, count() FROM numbers(0) GROUP BY ROLLUP(number) WITH TOTALS
    SETTINGS max_rows_to_group_by = 1000, group_by_overflow_mode = 'any', totals_mode = 'before_having'
);
SELECT count() FROM
(
    SELECT number, count() FROM numbers(0) GROUP BY CUBE(number) WITH TOTALS
    SETTINGS max_rows_to_group_by = 1000, group_by_overflow_mode = 'any', totals_mode = 'before_having'
);


