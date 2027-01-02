-- Lazy FINAL (query_plan_optimize_lazy_final) picks the row to keep for each key in a separate read.
-- A filter that runs before FINAL (an explicit PREWHERE, or a row policy with
-- apply_row_policy_after_final = 0) must apply to that read too: otherwise a key whose newest row
-- fails the filter loses its older row that passes it. Every answer is that of the ordinary FINAL read.

SET query_plan_optimize_lazy_final = 1, min_filtered_ratio_for_lazy_final = 0;
SET apply_row_policy_after_final = 0, apply_prewhere_after_final = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_two;
DROP TABLE IF EXISTS t_del;

-- Key 1's newest row has flag = 1, so a filter before FINAL keeps its older row and a filter after
-- FINAL drops the key. Key 2's newest row has flag = 0. Key 3 has no row with flag = 0.
CREATE TABLE t (k UInt64, flag UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY k;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 0, 1);
INSERT INTO t VALUES (1, 1, 2);
INSERT INTO t VALUES (2, 1, 1);
INSERT INTO t VALUES (2, 0, 2);
INSERT INTO t VALUES (3, 1, 1);
INSERT INTO t VALUES (3, 1, 2);

SELECT 'prewhere', arraySort(groupArray(k)) FROM t FINAL PREWHERE flag = 0;
SELECT 'prewhere count', count() FROM t FINAL PREWHERE flag = 0;

-- Filters after FINAL.
SELECT 'prewhere after final', arraySort(groupArray(k)) FROM t FINAL PREWHERE flag = 0 SETTINGS apply_prewhere_after_final = 1;
SELECT 'where', arraySort(groupArray(k)) FROM t FINAL WHERE flag = 0;

CREATE ROW POLICY p ON t AS RESTRICTIVE FOR SELECT USING flag = 0 TO ALL;
SELECT 'row policy', arraySort(groupArray(k)) FROM t FINAL;
SELECT 'row policy after final', arraySort(groupArray(k)) FROM t FINAL SETTINGS apply_row_policy_after_final = 1;
DROP ROW POLICY p ON t;

-- Key 4: version 1 passes both filters, version 2 only the row policy, version 3 only the PREWHERE.
-- If only one filter reaches the second read, the row it keeps fails the other filter.
CREATE TABLE t_two (k UInt64, flag UInt8, tier UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY k;
SYSTEM STOP MERGES t_two;
INSERT INTO t_two VALUES (4, 0, 1, 1);
INSERT INTO t_two VALUES (4, 0, 9, 2);
INSERT INTO t_two VALUES (4, 1, 1, 3);

CREATE ROW POLICY p ON t_two AS RESTRICTIVE FOR SELECT USING flag = 0 TO ALL;
SELECT 'row policy and prewhere', arraySort(groupArray((k, tier, version))) FROM t_two FINAL PREWHERE tier < 5;
SELECT 'row policy and prewhere use lazy FINAL', count() > 0
FROM (EXPLAIN SELECT arraySort(groupArray((k, tier, version))) FROM t_two FINAL PREWHERE tier < 5)
WHERE explain ILIKE '%LazyReadReplacingFinal%';

-- A filter with rand() is not copied into the second read, so lazy FINAL is not used.
SELECT 'rand', arraySort(groupArray((k, tier, version))) FROM t_two FINAL PREWHERE tier < 5 AND rand() % 1 = 0;
SELECT 'rand uses lazy FINAL', count() > 0
FROM (EXPLAIN SELECT arraySort(groupArray((k, tier, version))) FROM t_two FINAL PREWHERE tier < 5 AND rand() % 1 = 0)
WHERE explain ILIKE '%LazyReadReplacingFinal%';
DROP ROW POLICY p ON t_two;

-- Keys 1 and 2 as in t. Key 3's newest row is deleted.
CREATE TABLE t_del (k UInt64, flag UInt8, version UInt64, is_deleted UInt8)
ENGINE = ReplacingMergeTree(version, is_deleted) ORDER BY k;
SYSTEM STOP MERGES t_del;
INSERT INTO t_del VALUES (1, 0, 1, 0);
INSERT INTO t_del VALUES (1, 1, 2, 0);
INSERT INTO t_del VALUES (2, 1, 1, 0);
INSERT INTO t_del VALUES (2, 0, 2, 0);
INSERT INTO t_del VALUES (3, 0, 1, 0);
INSERT INTO t_del VALUES (3, 0, 2, 1);

CREATE ROW POLICY p ON t_del AS RESTRICTIVE FOR SELECT USING flag = 0 TO ALL;
SELECT 'is_deleted', arraySort(groupArray(k)) FROM t_del FINAL;
DROP ROW POLICY p ON t_del;

DROP TABLE t;
DROP TABLE t_two;
DROP TABLE t_del;
