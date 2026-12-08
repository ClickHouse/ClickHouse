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

-- The read applies `PREWHERE` before `WHERE`: for a row that `PREWHERE` drops, `WHERE` is not calculated,
-- and a column that only `WHERE` uses is not read. One conjunction of the two predicates for all rows does not keep this.
-- So with more than one predicate (row policy, `PREWHERE`, `WHERE`) the rows are dropped only after the lazy read.
SELECT 'PREWHERE and WHERE that can throw';
DROP TABLE IF EXISTS t_lazy_final_filter_stages;
CREATE TABLE t_lazy_final_filter_stages (k UInt8, ver UInt8, keep UInt8, nkeep Nullable(UInt8), x UInt8, denom UInt8)
ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_lazy_final_filter_stages;
INSERT INTO t_lazy_final_filter_stages VALUES (1, 1, 0, NULL, 0, 0);
INSERT INTO t_lazy_final_filter_stages VALUES (1, 2, 1, 1, 1, 1);
-- The two parts do not have this column: the read calculates the `DEFAULT` expression.
ALTER TABLE t_lazy_final_filter_stages ADD COLUMN d UInt8 DEFAULT intDiv(1, denom);
SELECT count() FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'enable';
-- `and` does not stop on NULL, but `PREWHERE` drops the row.
SELECT count() FROM t_lazy_final_filter_stages FINAL PREWHERE nkeep WHERE intDiv(1, x) = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'enable';
SELECT count() FROM t_lazy_final_filter_stages FINAL PREWHERE keep WHERE d = 1 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'force_enable';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE x = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT k FROM t_lazy_final_filter_stages FINAL PREWHERE keep = 1 WHERE x = 1 SETTINGS query_plan_optimize_lazy_final = 1)
WHERE explain LIKE '%Newest rows that pass the predicates%';
DROP TABLE t_lazy_final_filter_stages;

-- The read that builds the set of keys can calculate the parts of `WHERE` in separate steps of `PREWHERE`.
-- Without short-circuit evaluation, `and` does not keep this.
SELECT 'One predicate without short-circuit evaluation';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable')
WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable')
WHERE explain LIKE '%Newest rows that pass the predicates%';
SELECT count(), sum(key), sum(length(payload)) FROM t_lazy_final_filter FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 1, short_circuit_function_evaluation = 'disable';

DROP TABLE t_lazy_final_filter;
DROP TABLE t_lazy_final_filter_no_version;
