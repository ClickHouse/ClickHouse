-- Which WHERE conjuncts MergeTreeWhereOptimizer considers viable for PREWHERE when the conditions
-- may not be reordered (`allow_reorder_prewhere_conditions = 0`).
-- Expected behaviour: moving a condition from WHERE to PREWHERE is an optimization only, so whichever
-- way each viability rule decides, the result of the query must be the same -- see the
-- `allow_reorder_prewhere_conditions`, `optimize_move_to_prewhere` and `apply_string_filters_during_scan`
-- entries in src/Core/Settings.cpp ("The result of the query does not change"), i.e.
-- docs/en/operations/settings/settings.md. Therefore every case below asserts the result, not the plan.

DROP TABLE IF EXISTS t_viability;
DROP TABLE IF EXISTS r_viability;

CREATE TABLE t_viability (id UInt32, v UInt32, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8;
INSERT INTO t_viability SELECT number, number, concat('v', toString(number % 5)) FROM numbers(100);

-- Two inserts of overlapping keys, so FINAL has something to collapse. For the keys 0..49 the row
-- that survives replacement is the one from the second insert, with `v = 0`; the replaced row of the
-- first insert has `v = 5`. A condition on `v` that is evaluated before replacement therefore throws
-- away the surviving row and lets the replaced one through, which changes the result.
-- Merges are stopped for this table, so the replaced rows are never collapsed on disk and the FINAL
-- query below always has to do the replacement itself: the assertion does not depend on merge timing.
CREATE TABLE r_viability (id UInt32, v UInt32)
ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8;
SYSTEM STOP MERGES r_viability;
INSERT INTO r_viability SELECT number, 5 FROM numbers(100);
INSERT INTO r_viability SELECT number, 0 FROM numbers(50);

-- Guard for the FINAL case: without FINAL all 150 inserted rows are still readable, i.e. both versions
-- of the keys 0..49 are on disk and nothing was collapsed by a merge before the assertion below.
SELECT 'both versions on disk';
SELECT count() FROM r_viability;

SET allow_reorder_prewhere_conditions = 0, optimize_move_to_prewhere = 1,
    optimize_move_to_prewhere_if_final = 1, enable_multiple_prewhere_read_steps = 1;

-- The condition reads the single queried column, but that column is the ORDER BY ... LIMIT column,
-- which the dynamic top-k filter reads during the scan anyway, so the condition stays viable.
SELECT 'top-k filter column only';
SELECT v FROM t_viability WHERE v > 3 ORDER BY v LIMIT 5
SETTINGS use_skip_indexes_for_top_k = 1, use_top_k_dynamic_filtering = 1,
         query_plan_max_limit_for_top_k_optimization = 1000, apply_string_filters_during_scan = 0;

-- FINAL: `v` is not in the sorting key, so a condition on it may not be moved (the rows it rejects
-- can still replace a row that would otherwise be kept); `id` is the sorting key and `id > 10` is
-- deterministic over it, so that conjunct may be moved. Only the keys 50..99 are left after
-- replacement and `v > 1`; if `v > 1` were applied before replacement, the keys 11..49 would come
-- back with their replaced `v = 5`, i.e. 89 rows starting at `id` 11.
SELECT 'final';
SELECT count(), min(id), sum(v) FROM r_viability FINAL WHERE id > 10 AND v > 1
SETTINGS apply_string_filters_during_scan = 0;

-- The condition reads every queried column, there is no top-k filter and the string value filter is
-- off, so nothing is moved to PREWHERE.
SELECT 'every queried column read by the condition';
SELECT sum(v) FROM t_viability WHERE v > 3 SETTINGS apply_string_filters_during_scan = 0;

-- Same shape, but `startsWith(String column, non-empty constant)` is pushed into the scan as a string
-- value filter, which makes the condition viable even though it reads the only queried column.
SELECT 'string value filter pushed into the scan';
SELECT count() FROM t_viability WHERE startsWith(s, 'v1') SETTINGS apply_string_filters_during_scan = 1;

-- The same condition without the string value filter must count the same rows.
SELECT 'string value filter off';
SELECT count() FROM t_viability WHERE startsWith(s, 'v1') SETTINGS apply_string_filters_during_scan = 0;

DROP TABLE t_viability;
DROP TABLE r_viability;
