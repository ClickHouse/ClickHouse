-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- FINAL over a table whose sorting key was changed by ALTER: the data parts written with the previous
-- sorting key are not sorted by the current one, and FINAL has to give what a merge with the current key gives.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_final;

CREATE TABLE t_modify_key_final (k1 UInt64, k2 UInt64, v UInt64, s String, INDEX idx_s s TYPE set(10) GRANULARITY 1)
ENGINE = ReplacingMergeTree(v) PARTITION BY k2 % 2 ORDER BY (k1, k2)
SETTINGS index_granularity = 64, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_final;

INSERT INTO t_modify_key_final SELECT number % 10, number % 500, number, 'old1' FROM numbers(2000);
INSERT INTO t_modify_key_final SELECT number % 7, number % 500, 10000 + number, 'old2' FROM numbers(1000);

ALTER TABLE t_modify_key_final MODIFY ORDER BY k2;

-- For the even values of k2 below 400 the new rows win, for the odd ones the old rows have a greater version.
INSERT INTO t_modify_key_final SELECT number % 3, number % 400, if(number % 2 = 0, 30000 + number, number), 'new1' FROM numbers(400);

SELECT '-- expected';
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1)
FROM (SELECT k2, max(v) AS v, argMax(s, t_modify_key_final.v) AS s, argMax(k1, t_modify_key_final.v) AS k1 FROM t_modify_key_final GROUP BY k2);

SELECT '-- FINAL';
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL SETTINGS enable_vertical_final = 0;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL SETTINGS enable_vertical_final = 1;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL SETTINGS do_not_merge_across_partitions_select_final = 1;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL SETTINGS max_final_threads = 1, max_threads = 1;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL SETTINGS query_plan_optimize_lazy_final = 1;

SELECT '-- FINAL with a filter by the current key';
SELECT k2, v, s FROM t_modify_key_final FINAL WHERE k2 IN (122, 123, 450) ORDER BY k2;

SELECT '-- FINAL with a filter by a column of the previous key: the rows are chosen before they are filtered';
SELECT count(), sum(v) FROM (SELECT k2, max(v) AS v, argMax(k1, t_modify_key_final.v) AS k1 FROM t_modify_key_final GROUP BY k2) WHERE k1 = 2;
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE k1 = 2;
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE k1 = 2 SETTINGS do_not_merge_across_partitions_select_final = 1;

SELECT '-- FINAL with a filter that a skip index can use';
SELECT count(), sum(v) FROM (SELECT k2, max(v) AS v, argMax(s, t_modify_key_final.v) AS s FROM t_modify_key_final GROUP BY k2) WHERE s = 'old2';
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE s = 'old2' SETTINGS use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1;
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE s = 'old2' SETTINGS use_skip_indexes_if_final = 0;

SELECT '-- FINAL in the order of the current key';
SELECT k2, v, s FROM t_modify_key_final FINAL ORDER BY k2 LIMIT 4 SETTINGS optimize_read_in_order = 1;
SELECT k2, v, s FROM t_modify_key_final FINAL ORDER BY k2 DESC LIMIT 4 SETTINGS optimize_read_in_order = 1;

SELECT '-- after the merge';
SYSTEM START MERGES t_modify_key_final;
OPTIMIZE TABLE t_modify_key_final FINAL;
SELECT partition, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_final' AND active ORDER BY partition;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final;
SELECT count(), sum(v), countIf(s = 'old1'), countIf(s = 'old2'), countIf(s = 'new1'), sum(k1) FROM t_modify_key_final FINAL;
SELECT k2, v, s FROM t_modify_key_final FINAL WHERE k2 IN (122, 123, 450) ORDER BY k2;
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE k1 = 2;
SELECT count(), sum(v) FROM t_modify_key_final FINAL WHERE s = 'old2' SETTINGS use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1;
SELECT k2, v, s FROM t_modify_key_final FINAL ORDER BY k2 LIMIT 4 SETTINGS optimize_read_in_order = 1;

DROP TABLE t_modify_key_final;
