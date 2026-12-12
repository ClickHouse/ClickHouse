-- The lazy FINAL optimization (`query_plan_optimize_lazy_final`) replaces a FINAL read by several reads of the same
-- table. A `DEFAULT k IN table` of a column missing in a part must still build its set once for the whole query.

SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_default_set_lazy_final;
DROP TABLE IF EXISTS t_default_set_lazy_final_rhs;

CREATE TABLE t_default_set_lazy_final_rhs (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_default_set_lazy_final_rhs VALUES (1), (2);

CREATE TABLE t_default_set_lazy_final (k UInt8, ver UInt8) ENGINE = ReplacingMergeTree(ver) ORDER BY k;
SYSTEM STOP MERGES t_default_set_lazy_final;
INSERT INTO t_default_set_lazy_final VALUES (1, 1);
INSERT INTO t_default_set_lazy_final VALUES (1, 2);
INSERT INTO t_default_set_lazy_final VALUES (2, 1);

ALTER TABLE t_default_set_lazy_final ADD COLUMN f UInt8 DEFAULT k IN t_default_set_lazy_final_rhs;

SELECT sum(k) FROM t_default_set_lazy_final FINAL WHERE k IN (1, 2) SETTINGS query_plan_optimize_lazy_final = 1, log_comment = 'lazy_final_default_set_without_default';
SELECT sum(f) FROM t_default_set_lazy_final FINAL WHERE k IN (1, 2) SETTINGS query_plan_optimize_lazy_final = 1, log_comment = 'lazy_final_default_set_with_default';

SYSTEM FLUSH LOGS query_log;

-- Reading the column with the default adds exactly one build of a set: the one of the default.
SELECT
    sumIf(ProfileEvents['SetsBuiltFromSubquery'], log_comment = 'lazy_final_default_set_with_default')
    - sumIf(ProfileEvents['SetsBuiltFromSubquery'], log_comment = 'lazy_final_default_set_without_default')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'lazy_final_default_set_%';

DROP TABLE t_default_set_lazy_final;
DROP TABLE t_default_set_lazy_final_rhs;
