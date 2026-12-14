-- Issue #139899: optimize_move_to_prewhere_if_final moves a condition over a computed key expression to PREWHERE.
-- The expression, or the condition column itself, must not reach the FINAL merge (it was summed: x came back as 20,
-- c as 2, and a condition summed to 0 dropped the row).

SET max_threads = 1;
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;

DROP TABLE IF EXISTS t_06188_computed;

CREATE TABLE t_06188_computed (k UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_06188_computed;
INSERT INTO t_06188_computed SELECT 1, 1;
INSERT INTO t_06188_computed SELECT 1, 2;

SELECT k * 10 AS x, v FROM t_06188_computed FINAL WHERE x > 5;
SELECT k * 10 > 5 AS c, v FROM t_06188_computed FINAL WHERE c;
SELECT k * 10 > 5 AS c, v FROM t_06188_computed FINAL WHERE c AND v > 0;
SELECT (k * 10 > 5 AND toUInt8(1)) AS c, v FROM t_06188_computed FINAL WHERE c;
-- 128 + 128 wraps to 0 in UInt8.
SELECT k, v FROM t_06188_computed FINAL WHERE toUInt8(k * 128) AND v > 0;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k * 10 AS x, v FROM t_06188_computed FINAL WHERE x > 5)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_06188_computed;

-- The conditions left in WHERE keep their written order, so a guard still runs before the condition it protects.
DROP TABLE IF EXISTS t_06188_guard;

CREATE TABLE t_06188_guard (k UInt64, x Int64) ENGINE = ReplacingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_06188_guard;
INSERT INTO t_06188_guard VALUES (1, 0);
INSERT INTO t_06188_guard VALUES (2, 1);

SELECT count() FROM t_06188_guard FINAL WHERE x != 0 AND intDiv(1, x) > 0 AND k > 0;
SELECT count() FROM t_06188_guard FINAL WHERE x != 0 AND intDiv(1, x) > 0 AND k > 0
SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0;
SELECT count() FROM t_06188_guard FINAL WHERE (x != 0 AND intDiv(1, x) > 0) AND k > 0 AND (x != 0 AND intDiv(1, x) > 0)
SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t_06188_guard FINAL
    WHERE (x != 0 AND intDiv(1, x) > 0) AND k > 0 AND (x != 0 AND intDiv(1, x) > 0)
    SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_06188_guard;

-- A filter that is an alias of a conjunction still moves its key condition to PREWHERE.
DROP TABLE IF EXISTS t_06188_alias;

CREATE TABLE t_06188_alias (k UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_06188_alias;
INSERT INTO t_06188_alias SELECT number, 1 FROM numbers(10);
INSERT INTO t_06188_alias SELECT number, 2 FROM numbers(10);

SELECT k, v FROM (SELECT k, v, k * 10 > 50 AND v > 0 AS c FROM t_06188_alias FINAL) WHERE c ORDER BY k;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k, v FROM (SELECT k, v, k * 10 > 50 AND v > 0 AS c FROM t_06188_alias FINAL) WHERE c)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_06188_alias;
