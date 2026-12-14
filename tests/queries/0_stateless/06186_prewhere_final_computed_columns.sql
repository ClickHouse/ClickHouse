-- a condition moved to prewhere under final must not give computed columns to the merge

SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, explain_query_plan_default = 'pretty';

DROP TABLE IF EXISTS t_summing;
CREATE TABLE t_summing (k UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_summing;
INSERT INTO t_summing VALUES (1, 1);
INSERT INTO t_summing VALUES (1, 2);

SELECT k * 10 AS x, v FROM t_summing FINAL WHERE x > 5;
SELECT k * 10 > 5 AS c, v FROM t_summing FINAL WHERE c;
SELECT k * 10 > 5 AS c, v FROM t_summing FINAL WHERE c AND v > 0;
SELECT (k * 10 > 5 AND toUInt8(1)) AS c, v FROM t_summing FINAL WHERE c;
SELECT keep, v FROM (SELECT *, (k * 10 > 5 AND v > 0) AS keep FROM t_summing FINAL) WHERE keep;

-- the conditions still move, where does not compute them again, and the read gives only table columns
SELECT replaceRegexpOne(explain, '^[^A-Za-z]+', '')
FROM (EXPLAIN actions = 1 SELECT k * 10 AS x, v FROM t_summing FINAL WHERE x > 5 AND v > 0)
WHERE explain LIKE '%ilter column:%' OR explain LIKE ' %Output:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]+', '')
FROM (EXPLAIN actions = 1 SELECT v FROM (SELECT *, (k * 10 > 5 AND v > 0) AS keep FROM t_summing FINAL) WHERE keep)
WHERE explain LIKE '%ilter column:%' OR explain LIKE ' %Output:%';

DROP TABLE t_summing;

-- the conditions left in where keep their order
DROP TABLE IF EXISTS t_guard;
CREATE TABLE t_guard (k UInt64, x Int64) ENGINE = ReplacingMergeTree ORDER BY k;
INSERT INTO t_guard VALUES (1, 0), (2, 1);
SELECT count() FROM t_guard FINAL WHERE x != 0 AND intDiv(1, x) > 0 AND k > 0
SETTINGS short_circuit_function_evaluation_reorder_arguments = 0;
DROP TABLE t_guard;
