-- `EXPLAIN ESTIMATE` of a query planned with `make_distributed_plan` reports the estimate of the local plan.

DROP TABLE IF EXISTS t_explain_estimate_dp;
CREATE TABLE t_explain_estimate_dp (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 16;
INSERT INTO t_explain_estimate_dp SELECT number FROM numbers(128);
OPTIMIZE TABLE t_explain_estimate_dp FINAL;

SELECT database, table, parts, rows, marks FROM (EXPLAIN ESTIMATE SELECT * FROM t_explain_estimate_dp WHERE k < 40 SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0);
SELECT database, table, parts, rows, marks FROM (EXPLAIN ESTIMATE SELECT k % 3, count() FROM t_explain_estimate_dp WHERE k < 40 GROUP BY k % 3 SETTINGS make_distributed_plan = 1, max_rows_to_group_by = 0, distributed_plan_fallback_to_local_execution = 0);

DROP TABLE t_explain_estimate_dp;
