-- Tags: no-fasttest
-- no-fasttest: needs the XGBoost contrib, which is not built in the fast test.

-- predictXGBoost reads a dictionary that can reload while the query runs, so under FINAL a condition using it stays in WHERE
SET explain_query_plan_default = 'legacy';
SET enable_xgboost = 1;
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;
SET query_plan_optimize_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;

CREATE TABLE t_prewhere_final_xgboost (k UInt64, data String, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;
INSERT INTO t_prewhere_final_xgboost SELECT number, 'old', 1 FROM numbers(100);
INSERT INTO t_prewhere_final_xgboost SELECT number, 'new', 2 FROM numbers(100);

CREATE TABLE training_prewhere_final_xgboost (x1 Float64, y Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO training_prewhere_final_xgboost SELECT number, number FROM numbers(100);
CREATE DICTIONARY m_prewhere_final_xgboost (x1 Float64, y Float64) PRIMARY KEY (x1)
SOURCE(CLICKHOUSE(TABLE 'training_prewhere_final_xgboost'))
LAYOUT(XGBOOST(max_depth 4 eta 0.3 objective 'reg:squarederror' num_iterations 10)) LIFETIME(0);

SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_xgboost FINAL WHERE predictXGBoost('m_prewhere_final_xgboost', toFloat64(k)) > 0.5) WHERE explain LIKE '%Prewhere filter%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_xgboost FINAL WHERE k > 5) WHERE explain LIKE '%Prewhere filter%';

DROP DICTIONARY m_prewhere_final_xgboost;
DROP TABLE training_prewhere_final_xgboost;
DROP TABLE t_prewhere_final_xgboost;
