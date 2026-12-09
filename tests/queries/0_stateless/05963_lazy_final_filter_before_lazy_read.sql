-- Tags: no-random-settings, no-random-merge-tree-settings

-- Lazy FINAL calculates the predicates of the query in the read of the sorting key and drops the newest rows
-- that do not pass them before it reads the other columns lazily.

SET enable_analyzer = 1;
SET min_filtered_ratio_for_lazy_final = 0;
SET min_bytes_to_read_for_lazy_final = 0;
SET optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_lazy_final_filter;
DROP TABLE IF EXISTS t_lazy_final_filter_no_version;

CREATE TABLE t_lazy_final_filter (key UInt64, ver UInt64, tag UInt8, ntag Nullable(UInt8), payload String)
ENGINE = ReplacingMergeTree(ver) ORDER BY key SETTINGS index_granularity = 64;

CREATE TABLE t_lazy_final_filter_no_version (key UInt64, tag UInt8, ntag Nullable(UInt8), payload String)
ENGINE = ReplacingMergeTree ORDER BY key SETTINGS index_granularity = 64;

SYSTEM STOP MERGES t_lazy_final_filter;
SYSTEM STOP MERGES t_lazy_final_filter_no_version;

-- The first part has all keys, `tag = 5` for the keys below 100.
INSERT INTO t_lazy_final_filter SELECT number, 1, if(number < 100, 5, 0), if(number % 3 = 0, NULL, number % 2), repeat('a', 100) FROM numbers(1000);
-- The keys below 50 get a newer row that does not pass `tag = 5`: the old row passes, but the key is not in the result.
INSERT INTO t_lazy_final_filter SELECT number, 2, 7, 1, 'b' FROM numbers(50);
-- The keys from 500 to 549 get a newer row that passes `tag = 5`: the old row does not pass, but the key is in the result.
INSERT INTO t_lazy_final_filter SELECT number, 2, 5, NULL, 'cc' FROM numbers(500, 50);

INSERT INTO t_lazy_final_filter_no_version SELECT number, if(number < 100, 5, 0), if(number % 3 = 0, NULL, number % 2), repeat('a', 100) FROM numbers(1000);
INSERT INTO t_lazy_final_filter_no_version SELECT number, 7, 1, 'b' FROM numbers(50);
INSERT INTO t_lazy_final_filter_no_version SELECT number, 5, NULL, 'cc' FROM numbers(500, 50);

SELECT 'WHERE';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1;

SELECT 'Nullable predicate';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE ntag SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE ntag SETTINGS query_plan_optimize_lazy_final = 1;

SELECT 'PREWHERE and WHERE';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL PREWHERE key < 520 WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL PREWHERE key < 520 WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1;

SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL PREWHERE key < 520 WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';

SELECT 'PREWHERE and Nullable WHERE';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL PREWHERE key < 520 WHERE ntag SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL PREWHERE key < 520 WHERE ntag SETTINGS query_plan_optimize_lazy_final = 1;

SELECT 'No version column';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter_no_version FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter_no_version FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter_no_version FINAL WHERE ntag SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter_no_version FINAL WHERE ntag SETTINGS query_plan_optimize_lazy_final = 1;

SELECT 'The plan drops the rows before the lazy read';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter_no_version FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';

SELECT 'A predicate that is not deterministic stays above the lazy read only';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 AND rand() >= 0 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 AND rand() >= 0 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE tag = 5 AND rand() >= 0 SETTINGS query_plan_optimize_lazy_final = 1;

-- The read applies the row policy, `PREWHERE` and `WHERE` in stages: for a row that an earlier stage drops,
-- a later predicate is not calculated. Lazy FINAL also calculates a stage only for the rows that pass the earlier stages.
SELECT 'Stages of predicates that can throw';
DROP TABLE IF EXISTS t_lazy_final_filter_stages;
CREATE TABLE t_lazy_final_filter_stages (k UInt8, ver UInt8, keep UInt8, nkeep Nullable(UInt8), x UInt8, denom UInt8)
ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_lazy_final_filter_stages;
INSERT INTO t_lazy_final_filter_stages VALUES (1, 1, 0, NULL, 0, 0), (2, 1, 1, 1, 1, 1), (3, 1, 1, 1, 1, 1);
INSERT INTO t_lazy_final_filter_stages VALUES (1, 2, 1, 1, 1, 1), (3, 2, 0, NULL, 0, 0);

SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
-- `PREWHERE` drops a row with NULL.
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE nkeep WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE nkeep WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
-- `WHERE` uses the column that `PREWHERE` calculates.
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE keep = 1 AND intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
-- Three stages.
CREATE ROW POLICY 05963_policy ON t_lazy_final_filter_stages USING keep = 1 TO ALL;
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE intDiv(1, x) = 1 WHERE intDiv(2, denom) = 2 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE intDiv(1, x) = 1 WHERE intDiv(2, denom) = 2 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP ROW POLICY 05963_policy ON t_lazy_final_filter_stages;

-- The stages do not need short-circuit evaluation.
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable')
WHERE explain LIKE '%Newest rows that pass the predicates%';


-- The step that calculates several stages does not keep the aggregation in the order of the sorting key.
SELECT arraySort(groupArray(k)) FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, optimize_aggregation_in_order = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, optimize_aggregation_in_order = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP TABLE t_lazy_final_filter_stages;

-- The two parts do not have the column `d`, so the read calculates its `DEFAULT` expression. The read with `PREWHERE`
-- does not calculate it for a row that `PREWHERE` drops, but the read of the sorting key gets all rows.
-- So with such a column in a later stage, the rows are dropped only after the lazy read.
SELECT 'Column with a DEFAULT expression that can throw';
DROP TABLE IF EXISTS t_lazy_final_filter_default;
CREATE TABLE t_lazy_final_filter_default (k UInt8, ver UInt8, keep UInt8, denom UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_lazy_final_filter_default;
INSERT INTO t_lazy_final_filter_default VALUES (1, 1, 0, 0);
INSERT INTO t_lazy_final_filter_default VALUES (1, 2, 1, 1);
ALTER TABLE t_lazy_final_filter_default ADD COLUMN d UInt8 DEFAULT intDiv(1, denom);
SELECT count() FROM t_lazy_final_filter_default FINAL PREWHERE keep WHERE d = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_default FINAL PREWHERE keep WHERE d = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_default FINAL PREWHERE keep WHERE d = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP TABLE t_lazy_final_filter_default;

-- The parts have the column with the old type: the mutation of `MODIFY COLUMN` did not finish.
-- The read converts the column to the new type, and the conversion can throw an exception.
SELECT 'Column with an old type in the parts';
DROP TABLE IF EXISTS t_lazy_final_filter_old_type;
CREATE TABLE t_lazy_final_filter_old_type (k UInt8, ver UInt8, keep UInt8, x String) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_lazy_final_filter_old_type;
INSERT INTO t_lazy_final_filter_old_type VALUES (1, 1, 0, 'bad');
INSERT INTO t_lazy_final_filter_old_type VALUES (1, 2, 1, '1');
ALTER TABLE t_lazy_final_filter_old_type MODIFY COLUMN x UInt8 SETTINGS mutations_sync = 0, alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_lazy_final_filter_old_type' FORMAT Null;
SELECT count() FROM t_lazy_final_filter_old_type FINAL PREWHERE keep WHERE x = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_old_type FINAL PREWHERE keep WHERE x = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_old_type FINAL PREWHERE keep WHERE x = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP TABLE t_lazy_final_filter_old_type;

-- The read calculates the conjuncts of one predicate in separate steps, so a later conjunct is not calculated
-- and its columns are not filled for a row that an earlier conjunct drops.
SELECT 'Conjuncts of one predicate';
DROP TABLE IF EXISTS t_lazy_final_filter_conjuncts;
CREATE TABLE t_lazy_final_filter_conjuncts (k UInt8, ver UInt8, keep UInt8, nkeep Nullable(UInt8), denom UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_lazy_final_filter_conjuncts;
INSERT INTO t_lazy_final_filter_conjuncts VALUES (1, 1, 0, NULL, 0);
INSERT INTO t_lazy_final_filter_conjuncts VALUES (1, 2, 1, 1, 1);
SELECT count() FROM t_lazy_final_filter_conjuncts FINAL PREWHERE nkeep AND intDiv(1, denom) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM t_lazy_final_filter_conjuncts FINAL WHERE nkeep AND intDiv(1, denom) = 1 SETTINGS query_plan_optimize_lazy_final = 1, optimize_move_to_prewhere = 1;
SELECT count() FROM t_lazy_final_filter_conjuncts FINAL PREWHERE keep AND nkeep WHERE nkeep AND intDiv(1, denom) = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_conjuncts FINAL PREWHERE nkeep AND intDiv(1, denom) = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
ALTER TABLE t_lazy_final_filter_conjuncts ADD COLUMN d UInt8 DEFAULT intDiv(1, denom);
SELECT count() FROM t_lazy_final_filter_conjuncts FINAL PREWHERE keep = 1 AND d = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_conjuncts FINAL PREWHERE keep = 1 AND d = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_conjuncts FINAL PREWHERE keep = 1 AND d = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';

-- The read calculates a cheap conjunct before a conjunct that is not cheap (`short_circuit_function_evaluation_reorder_arguments`).
SELECT count() FROM t_lazy_final_filter_conjuncts FINAL WHERE intDiv(1, denom) = 1 AND keep = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_conjuncts FINAL WHERE intDiv(1, denom) = 1 AND keep = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP TABLE t_lazy_final_filter_conjuncts;

-- The lazy FINAL plan adds columns with internal names. A column of the table can have the same name.
SELECT 'Column of the table with an internal name';
DROP TABLE IF EXISTS t_lazy_final_filter_name;
CREATE TABLE t_lazy_final_filter_name (__lazy_final_filter UInt8, ver UInt8, flag UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY __lazy_final_filter;
SYSTEM STOP MERGES t_lazy_final_filter_name;
INSERT INTO t_lazy_final_filter_name VALUES (1, 1, 1), (2, 1, 1), (3, 1, 1);
INSERT INTO t_lazy_final_filter_name VALUES (1, 2, 1), (2, 2, 1), (3, 2, 1);
SELECT arraySort(groupArray(__lazy_final_filter)) FROM t_lazy_final_filter_name FINAL WHERE flag = 1 SETTINGS query_plan_optimize_lazy_final = 1;
SELECT count() FROM (EXPLAIN SELECT ver FROM t_lazy_final_filter_name FINAL WHERE flag = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
DROP TABLE t_lazy_final_filter_name;

DROP TABLE IF EXISTS t_lazy_final_tiebreaker_name;
CREATE TABLE t_lazy_final_tiebreaker_name (__lazy_final_tiebreaker UInt64, flag UInt8) ENGINE = ReplacingMergeTree ORDER BY __lazy_final_tiebreaker;
SYSTEM STOP MERGES t_lazy_final_tiebreaker_name;
INSERT INTO t_lazy_final_tiebreaker_name VALUES (1, 1), (2, 1), (3, 1);
INSERT INTO t_lazy_final_tiebreaker_name VALUES (1, 1), (2, 1), (3, 1);
SELECT arraySort(groupArray(__lazy_final_tiebreaker)) FROM t_lazy_final_tiebreaker_name FINAL WHERE flag = 1 SETTINGS query_plan_optimize_lazy_final = 1;
DROP TABLE t_lazy_final_tiebreaker_name;

DROP TABLE IF EXISTS t_lazy_final_aggregate_name;
CREATE TABLE t_lazy_final_aggregate_name (`max(__lazy_final_tiebreaker)` UInt64, flag UInt8) ENGINE = ReplacingMergeTree ORDER BY `max(__lazy_final_tiebreaker)`;
SYSTEM STOP MERGES t_lazy_final_aggregate_name;
INSERT INTO t_lazy_final_aggregate_name VALUES (1, 1), (2, 1), (3, 1);
INSERT INTO t_lazy_final_aggregate_name VALUES (1, 1), (2, 1), (3, 1);
SELECT arraySort(groupArray(`max(__lazy_final_tiebreaker)`)) FROM t_lazy_final_aggregate_name FINAL WHERE flag = 1 SETTINGS query_plan_optimize_lazy_final = 1;
DROP TABLE t_lazy_final_aggregate_name;

-- The filter does not need short-circuit evaluation.
SELECT 'Short-circuit evaluation is disabled';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable')
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable')
WHERE explain LIKE '%Newest rows that pass the predicates%';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable';

DROP TABLE t_lazy_final_filter;
DROP TABLE t_lazy_final_filter_no_version;
