-- Tags: no-random-settings, no-random-merge-tree-settings

-- With skip indexes and `use_skip_indexes_if_final_exact_mode`, lazy FINAL is applied only if the expansion of
-- the ranges by the primary key is at least `min_skip_index_expansion_ratio_for_lazy_final`: the set of keys
-- can filter only the granules that the expansion added.

SET enable_analyzer = 1;
SET use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1;
SET optimize_move_to_prewhere = 0;
SET query_plan_optimize_lazy_final = 1;
SET min_filtered_ratio_for_lazy_final = 0;

DROP TABLE IF EXISTS t_lazy_final_gate_small;
DROP TABLE IF EXISTS t_lazy_final_gate_large;

-- The same keys have `tag = 5` in all parts, so the expansion adds almost no granules.
CREATE TABLE t_lazy_final_gate_small (key UInt64, ver UInt64, tag UInt8, payload String, INDEX idx_tag tag TYPE minmax GRANULARITY 1)
ENGINE = ReplacingMergeTree(ver) ORDER BY key SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_lazy_final_gate_small;
INSERT INTO t_lazy_final_gate_small SELECT number, 1, if(number >= 6400 AND number < 12800, 5, 0), 'a' FROM numbers(64000);
INSERT INTO t_lazy_final_gate_small SELECT number, 2, if(number >= 6400 AND number < 12800, 5, 0), 'b' FROM numbers(64000);
INSERT INTO t_lazy_final_gate_small SELECT number, 3, if(number >= 6400 AND number < 12800, 5, 0), 'c' FROM numbers(64000);

-- Only the first part has `tag = 5`, so the expansion adds the granules of the five other parts: 6 times more granules.
CREATE TABLE t_lazy_final_gate_large (key UInt64, ver UInt64, tag UInt8, payload String, INDEX idx_tag tag TYPE minmax GRANULARITY 1)
ENGINE = ReplacingMergeTree(ver) ORDER BY key SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_lazy_final_gate_large;
INSERT INTO t_lazy_final_gate_large SELECT number, 1, if(number >= 6400 AND number < 12800, 5, 0), 'a' FROM numbers(64000);
-- The keys from 6400 to 6499 have no newer row, so they are in the result.
INSERT INTO t_lazy_final_gate_large SELECT number, 2, 0, 'b' FROM numbers(64000) WHERE number < 6400 OR number >= 6500;
INSERT INTO t_lazy_final_gate_large SELECT number, 3, 0, 'c' FROM numbers(64000) WHERE number < 6400 OR number >= 6500;
INSERT INTO t_lazy_final_gate_large SELECT number, 4, 0, 'd' FROM numbers(64000) WHERE number < 6400 OR number >= 6500;
INSERT INTO t_lazy_final_gate_large SELECT number, 5, 0, 'e' FROM numbers(64000) WHERE number < 6400 OR number >= 6500;
INSERT INTO t_lazy_final_gate_large SELECT number, 6, 0, 'f' FROM numbers(64000) WHERE number < 6400 OR number >= 6500;

SELECT 'small expansion, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_gate_small FINAL WHERE tag = 5) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'small expansion, no check, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_gate_small FINAL WHERE tag = 5 SETTINGS min_skip_index_expansion_ratio_for_lazy_final = 0) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'small expansion, no skip indexes, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_gate_small FINAL WHERE tag = 5 SETTINGS use_skip_indexes = 0) WHERE explain LIKE '%LazyReadReplacingFinal%';
SELECT 'large expansion, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_gate_large FINAL WHERE tag = 5) WHERE explain LIKE '%LazyReadReplacingFinal%';

SELECT 'large expansion, higher minimum, lazy FINAL in plan';
SELECT count() FROM (EXPLAIN SELECT key, payload FROM t_lazy_final_gate_large FINAL WHERE tag = 5 SETTINGS min_skip_index_expansion_ratio_for_lazy_final = 10) WHERE explain LIKE '%LazyReadReplacingFinal%';

SELECT 'results';
SELECT count(), sum(key), sum(ver) FROM t_lazy_final_gate_small FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(ver) FROM t_lazy_final_gate_small FINAL WHERE tag = 5;
SELECT count(), sum(key), sum(ver) FROM t_lazy_final_gate_large FINAL WHERE tag = 5 SETTINGS query_plan_optimize_lazy_final = 0;
SELECT count(), sum(key), sum(ver) FROM t_lazy_final_gate_large FINAL WHERE tag = 5;

DROP TABLE t_lazy_final_gate_small;
DROP TABLE t_lazy_final_gate_large;
