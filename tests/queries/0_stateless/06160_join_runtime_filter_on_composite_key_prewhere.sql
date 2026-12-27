-- When a query reads only the keys of a JOIN from a `MergeTree` table, the runtime filter on the tuple of the keys
-- involves all the columns that are read. Such a condition normally stays out of PREWHERE, which gains nothing from
-- reading every column for it. But the filters of the single keys are moved to PREWHERE, and they read all of these
-- columns. So the filter on the tuple is moved after them: otherwise it alone would be left in a filter step after
-- the read, and the read would have to pass the results of the moved conditions on to that step.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_on_composite_key = 1;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, optimize_move_to_prewhere_if_final = 1;
SET move_all_conditions_to_prewhere = 1;

DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS probe_final;
DROP TABLE IF EXISTS build;

CREATE TABLE probe (k1 UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build (k1 UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();

-- Every value of each key of `probe` is in `build`, but only 20 of its 2000 pairs are.
INSERT INTO probe SELECT number % 100, number % 2000, number FROM numbers(100000);
INSERT INTO build SELECT number % 100, (number + 1) % 2000 FROM numbers(2000);
INSERT INTO build SELECT number, number FROM numbers(20);

-- Below, `in_prewhere` are the runtime filters that the read applies in PREWHERE,
-- and `in_filter_step` are the ones left in a filter step after it.

SELECT '-- only the keys are read: the filter on the tuple follows the filters of the keys to PREWHERE';
SELECT
    arraySort(extractAll(anyIf(explain, explain LIKE '%Runtime filters:%'), 'RF\\d+\\(.*? from build\\)')) AS in_prewhere,
    arraySort(arrayFlatten(groupArrayIf(extractAll(explain, 'RF\\d+\\(.*? from build\\)'), explain LIKE '%Filter column:%'))) AS in_filter_step
FROM (SELECT replaceAll(explain, currentDatabase() || '.', '') AS explain FROM
    (EXPLAIN actions = 1 SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2))
FORMAT Vertical;

SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2;
SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS join_runtime_filter_on_composite_key = 0;
SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS enable_join_runtime_filters = 0;

SELECT '-- the same when the conditions keep their order in PREWHERE';
SELECT
    arraySort(extractAll(anyIf(explain, explain LIKE '%Runtime filters:%'), 'RF\\d+\\(.*? from build\\)')) AS in_prewhere,
    arraySort(arrayFlatten(groupArrayIf(extractAll(explain, 'RF\\d+\\(.*? from build\\)'), explain LIKE '%Filter column:%'))) AS in_filter_step
FROM (SELECT replaceAll(explain, currentDatabase() || '.', '') AS explain FROM
    (EXPLAIN actions = 1 SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS allow_reorder_prewhere_conditions = 0))
FORMAT Vertical;

SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS allow_reorder_prewhere_conditions = 0;

SELECT '-- one more column is read: the filter on the tuple is an ordinary condition for PREWHERE';
SELECT
    arraySort(extractAll(anyIf(explain, explain LIKE '%Runtime filters:%'), 'RF\\d+\\(.*? from build\\)')) AS in_prewhere,
    arraySort(arrayFlatten(groupArrayIf(extractAll(explain, 'RF\\d+\\(.*? from build\\)'), explain LIKE '%Filter column:%'))) AS in_filter_step
FROM (SELECT replaceAll(explain, currentDatabase() || '.', '') AS explain FROM
    (EXPLAIN actions = 1 SELECT count(), sum(v) FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2))
FORMAT Vertical;

SELECT count(), sum(v) FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2;
SELECT count(), sum(v) FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS enable_join_runtime_filters = 0;

SELECT '-- one key, and only it is read: nothing else brings its column to PREWHERE, so its filter stays after the read';
SELECT
    arraySort(extractAll(anyIf(explain, explain LIKE '%Runtime filters:%'), 'RF\\d+\\(.*? from build\\)')) AS in_prewhere,
    arraySort(arrayFlatten(groupArrayIf(extractAll(explain, 'RF\\d+\\(.*? from build\\)'), explain LIKE '%Filter column:%'))) AS in_filter_step
FROM (SELECT replaceAll(explain, currentDatabase() || '.', '') AS explain FROM
    (EXPLAIN actions = 1 SELECT count() FROM probe AS p INNER JOIN build AS b ON p.k1 = b.k1))
FORMAT Vertical;

SELECT '-- FINAL: a filter on a column outside the sorting key must see the rows after the merge, and so must the filter on the tuple';
CREATE TABLE probe_final (k1 UInt64, k2 UInt64) ENGINE = ReplacingMergeTree ORDER BY k1;
SYSTEM STOP MERGES probe_final;
-- The second insert replaces every row, and none of the new rows has a pair in `build`. The replaced rows have.
INSERT INTO probe_final SELECT number, number FROM numbers(100);
INSERT INTO probe_final SELECT number, number + 1000 FROM numbers(100);

SELECT
    arraySort(extractAll(anyIf(explain, explain LIKE '%Runtime filters:%'), 'RF\\d+\\(.*? from build\\)')) AS in_prewhere,
    arraySort(arrayFlatten(groupArrayIf(extractAll(explain, 'RF\\d+\\(.*? from build\\)'), explain LIKE '%Filter column:%'))) AS in_filter_step
FROM (SELECT replaceAll(explain, currentDatabase() || '.', '') AS explain FROM
    (EXPLAIN actions = 1 SELECT count() FROM probe_final AS p FINAL INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2))
FORMAT Vertical;

SELECT count() FROM probe_final AS p FINAL INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2;
SELECT count() FROM probe_final AS p FINAL INNER JOIN build AS b ON p.k1 = b.k1 AND p.k2 = b.k2 SETTINGS enable_join_runtime_filters = 0;

DROP TABLE probe;
DROP TABLE probe_final;
DROP TABLE build;

-- The filter on the tuple keeps the place of a key expression that may throw: it must not be moved to PREWHERE
-- before a condition that guards it and stays in WHERE, even after the other conditions have read all its columns.
-- With `query_plan_merge_filters = 0` the runtime filters stay in their own step below the WHERE filter, so the key
-- expression runs before the guard regardless of PREWHERE (on master too); the filters must be merged for this case.
CREATE TABLE probe_guarded (s String, k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build_guarded (a UInt64, b UInt64) ENGINE = Memory;
INSERT INTO probe_guarded VALUES ('', 1), ('1', 1), ('2', 2);
INSERT INTO build_guarded VALUES (1, 1), (2, 2);

SELECT count()
FROM probe_guarded AS p INNER JOIN build_guarded AS b ON toUInt64(p.s) = b.a AND p.k = b.b
WHERE length(p.s) + p.k > 1 AND p.s != 'foo' AND p.k > 0
SETTINGS join_algorithm = 'hash', move_all_conditions_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, query_plan_merge_filters = 1;

DROP TABLE probe_guarded;
DROP TABLE build_guarded;
