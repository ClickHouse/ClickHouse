-- Cases of 04652_lazy_final_pre_final_row_filter that need a split read or a bare column as the filter.

SET query_plan_optimize_lazy_final = 1, min_filtered_ratio_for_lazy_final = 0;
SET apply_row_policy_after_final = 0, apply_prewhere_after_final = 0;
-- A part written with optimize_on_insert = 0 counts as intersecting, and nothing would be split.
SET optimize_on_insert = 1;

-- Key 1 is in two parts and keys 2 and 10 are each in one, so lazy FINAL splits the parts and reads
-- keys 2 and 10 without FINAL.
DROP TABLE IF EXISTS t_mix;
CREATE TABLE t_mix (k UInt64, flag UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY k;
SYSTEM STOP MERGES t_mix;
INSERT INTO t_mix VALUES (1, 0, 1);
INSERT INTO t_mix VALUES (1, 1, 2);
INSERT INTO t_mix VALUES (2, 0, 1);
INSERT INTO t_mix VALUES (10, 0, 1);

SELECT 'prewhere', arraySort(groupArray(k)) FROM t_mix FINAL PREWHERE flag = 0;
SELECT 'split', count() > 0
FROM (EXPLAIN indexes = 1 SELECT arraySort(groupArray(k)) FROM t_mix FINAL PREWHERE flag = 0)
WHERE explain ILIKE '%NonIntersectingSplit%';

-- A filter with rand() makes lazy FINAL unavailable, and then the parts must not be split either,
-- or the ordinary FINAL read loses keys 2 and 10.
SELECT 'rand', arraySort(groupArray(k)) FROM t_mix FINAL PREWHERE flag = 0 AND rand() % 1 = 0;
SELECT 'rand split', count() > 0
FROM (EXPLAIN indexes = 1 SELECT arraySort(groupArray(k)) FROM t_mix FINAL PREWHERE flag = 0 AND rand() % 1 = 0)
WHERE explain ILIKE '%NonIntersectingSplit%';

-- The condition is a column that the second read, or the key of the read that collects the keys, needs too.
SELECT 'bare prewhere', arraySort(groupArray((k, version))) FROM t_mix FINAL PREWHERE version;
SELECT 'bare prewhere on the key', arraySort(groupArray((k, version))) FROM t_mix FINAL PREWHERE k;

CREATE ROW POLICY p ON t_mix AS RESTRICTIVE FOR SELECT USING k TO ALL;
SELECT 'bare row policy on the key', arraySort(groupArray((k, version))) FROM t_mix FINAL;
DROP ROW POLICY p ON t_mix;

-- The PREWHERE reads the column that is the row policy's whole condition.
CREATE ROW POLICY p ON t_mix AS RESTRICTIVE FOR SELECT USING flag TO ALL;
SELECT 'bare row policy and prewhere', arraySort(groupArray(k)) FROM t_mix FINAL PREWHERE flag = 1;
DROP ROW POLICY p ON t_mix;

DROP TABLE t_mix;
