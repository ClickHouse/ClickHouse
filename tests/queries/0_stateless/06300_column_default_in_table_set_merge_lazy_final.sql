-- A `Merge` read over views with lazy `FINAL` (`query_plan_optimize_lazy_final`) must share the set of a
-- `DEFAULT k IN table` of a column missing in a part between all its children, including the
-- `LazilyReadFromMergeTree` step that the lazy `FINAL` optimization creates: the set is built once for the query.

SET enable_parallel_replicas = 0;
SET max_threads = 1;
SET query_plan_optimize_lazy_final = 1;
SET min_filtered_ratio_for_lazy_final = 0;

DROP TABLE IF EXISTS v1_default_set_merge_lazy_final;
DROP TABLE IF EXISTS v2_default_set_merge_lazy_final;
DROP TABLE IF EXISTS t_default_set_merge_lazy_final;
DROP TABLE IF EXISTS rhs_default_set_merge_lazy_final;

CREATE TABLE rhs_default_set_merge_lazy_final (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO rhs_default_set_merge_lazy_final VALUES (3);

CREATE TABLE t_default_set_merge_lazy_final (k UInt64, ver UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_default_set_merge_lazy_final;
INSERT INTO t_default_set_merge_lazy_final VALUES (1, 1);
INSERT INTO t_default_set_merge_lazy_final VALUES (1, 2);

ALTER TABLE t_default_set_merge_lazy_final ADD COLUMN f UInt8 DEFAULT toUInt64(3) IN rhs_default_set_merge_lazy_final;

CREATE VIEW v1_default_set_merge_lazy_final AS SELECT k, f FROM t_default_set_merge_lazy_final FINAL WHERE k IN (1, 2);
CREATE VIEW v2_default_set_merge_lazy_final AS SELECT k, f FROM t_default_set_merge_lazy_final FINAL WHERE k IN (1, 2);

SELECT _table, k, f FROM merge(currentDatabase(), '^v[12]_default_set_merge_lazy_final$') ORDER BY _table, k
SETTINGS log_comment = 'merge_lazy_final_default_set_with_default';
SELECT _table, k FROM merge(currentDatabase(), '^v[12]_default_set_merge_lazy_final$') ORDER BY _table, k
SETTINGS log_comment = 'merge_lazy_final_default_set_without_default';

SYSTEM FLUSH LOGS query_log;

-- Reading the column with the default adds exactly one build of a set: the one of the default.
SELECT
    sumIf(ProfileEvents['SetsBuiltFromSubquery'], log_comment = 'merge_lazy_final_default_set_with_default')
    - sumIf(ProfileEvents['SetsBuiltFromSubquery'], log_comment = 'merge_lazy_final_default_set_without_default')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'merge_lazy_final_default_set_%';

DROP TABLE v1_default_set_merge_lazy_final;
DROP TABLE v2_default_set_merge_lazy_final;
DROP TABLE t_default_set_merge_lazy_final;
DROP TABLE rhs_default_set_merge_lazy_final;
