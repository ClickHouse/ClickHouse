-- Regression test for issue #111312: optimize_move_to_prewhere_if_final returned wrong
-- results on SummingMergeTree FINAL when an implicit-boolean WHERE on the sorting key
-- (e.g. `WHERE k`) was moved to PREWHERE. The analyzer aliases the key column, and moving
-- that alias below FINAL fed a second copy of the key into the merge, which summed it across
-- the unmerged parts (k came back as k * number_of_parts). The optimization must still be
-- applied, only the key must be preserved.

SET max_threads = 1;
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;
-- Pin the new-planner prewhere optimization: the runner disables it with 5% probability,
-- which would make the "optimization still fires" EXPLAIN assertion below flaky.

DROP TABLE IF EXISTS t_04545_summing;

CREATE TABLE t_04545_summing (k UInt32, s Int64)
ENGINE = SummingMergeTree ORDER BY k SETTINGS optimize_on_insert = 0;

SYSTEM STOP MERGES t_04545_summing;
INSERT INTO t_04545_summing SELECT number % 100, 3 FROM numbers(100);
INSERT INTO t_04545_summing SELECT number % 100, 3 FROM numbers(100);
INSERT INTO t_04545_summing SELECT number % 100, 3 FROM numbers(100);

-- The key k must be preserved (1, 2, 3, ...), not summed across the 3 parts; s must be 9.
SELECT k, s FROM t_04545_summing FINAL WHERE k GROUP BY k, s ORDER BY k, s LIMIT 5;

-- Must match the result with the optimization disabled.
SELECT k, s FROM t_04545_summing FINAL WHERE k GROUP BY k, s ORDER BY k, s LIMIT 5
SETTINGS optimize_move_to_prewhere_if_final = 0;

-- The optimization must still fire: the filter on k is moved to PREWHERE.
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k, s FROM t_04545_summing FINAL WHERE k GROUP BY k, s)
WHERE explain ILIKE '%Prewhere filter column:%k%';

DROP TABLE t_04545_summing;

-- Composite sorting key: implicit-bool filter on the second key column must not sum a or b.
DROP TABLE IF EXISTS t_04545_composite;

CREATE TABLE t_04545_composite (a UInt32, b UInt32, val Int64)
ENGINE = SummingMergeTree ORDER BY (a, b) SETTINGS optimize_on_insert = 0;

SYSTEM STOP MERGES t_04545_composite;
INSERT INTO t_04545_composite SELECT number % 10, number % 7 + 1, 5 FROM numbers(100);
INSERT INTO t_04545_composite SELECT number % 10, number % 7 + 1, 5 FROM numbers(100);

SELECT a, b, val FROM t_04545_composite FINAL WHERE b GROUP BY a, b, val ORDER BY a, b LIMIT 4;
SELECT a, b, val FROM t_04545_composite FINAL WHERE b GROUP BY a, b, val ORDER BY a, b LIMIT 4
SETTINGS optimize_move_to_prewhere_if_final = 0;

DROP TABLE t_04545_composite;

-- CoalescingMergeTree shares the same FINAL merge path and must be correct as well.
DROP TABLE IF EXISTS t_04545_coalescing;

CREATE TABLE t_04545_coalescing (k UInt32, s Int64)
ENGINE = CoalescingMergeTree ORDER BY k SETTINGS optimize_on_insert = 0;

SYSTEM STOP MERGES t_04545_coalescing;
INSERT INTO t_04545_coalescing SELECT number % 100, 3 FROM numbers(100);
INSERT INTO t_04545_coalescing SELECT number % 100, 3 FROM numbers(100);

SELECT k FROM t_04545_coalescing FINAL WHERE k GROUP BY k, s ORDER BY k LIMIT 5;

DROP TABLE t_04545_coalescing;

-- Issue #139899: a moved condition over a computed key expression. The expression, or the condition column itself,
-- must not reach the merge (it was summed: x came back as 20, c as 2, and with 256 parts c summed to 0 dropped the row).
DROP TABLE IF EXISTS t_04545_computed;

CREATE TABLE t_04545_computed (k UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_04545_computed;
INSERT INTO t_04545_computed SELECT 1, 1;
INSERT INTO t_04545_computed SELECT 1, 2;

SELECT k * 10 AS x, v FROM t_04545_computed FINAL WHERE x > 5;
SELECT k * 10 > 5 AS c, v FROM t_04545_computed FINAL WHERE c;
SELECT k * 10 > 5 AS c, v FROM t_04545_computed FINAL WHERE c AND v > 0;
SELECT (k * 10 > 5 AND toUInt8(1)) AS c, v FROM t_04545_computed FINAL WHERE c;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k * 10 AS x, v FROM t_04545_computed FINAL WHERE x > 5)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_04545_computed;

DROP TABLE IF EXISTS t_04545_computed_parts;

CREATE TABLE t_04545_computed_parts (k UInt64, d UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY (k, d);

SYSTEM STOP MERGES t_04545_computed_parts;
INSERT INTO t_04545_computed_parts SELECT 1, 0, 1 FROM numbers(256)
SETTINGS max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT k, v FROM t_04545_computed_parts FINAL WHERE k * 10 > 5 AND v > 0;

DROP TABLE t_04545_computed_parts;

-- The conditions left in WHERE keep their written order, so a guard still runs before the condition it protects.
DROP TABLE IF EXISTS t_04545_guard;

CREATE TABLE t_04545_guard (k UInt64, x Int64) ENGINE = ReplacingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_04545_guard;
INSERT INTO t_04545_guard VALUES (1, 0);
INSERT INTO t_04545_guard VALUES (2, 1);

SELECT count() FROM t_04545_guard FINAL WHERE x != 0 AND intDiv(1, x) > 0 AND k > 0;
SELECT count() FROM t_04545_guard FINAL WHERE x != 0 AND intDiv(1, x) > 0 AND k > 0
SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0;
SELECT count() FROM t_04545_guard FINAL WHERE (x != 0 AND intDiv(1, x) > 0) AND k > 0 AND (x != 0 AND intDiv(1, x) > 0)
SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t_04545_guard FINAL
    WHERE (x != 0 AND intDiv(1, x) > 0) AND k > 0 AND (x != 0 AND intDiv(1, x) > 0)
    SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_04545_guard;

-- A filter that is an alias of a conjunction still moves its key condition to PREWHERE.
DROP TABLE IF EXISTS t_04545_alias;

CREATE TABLE t_04545_alias (k UInt64, v UInt64) ENGINE = SummingMergeTree ORDER BY k;

SYSTEM STOP MERGES t_04545_alias;
INSERT INTO t_04545_alias SELECT number, 1 FROM numbers(10);
INSERT INTO t_04545_alias SELECT number, 2 FROM numbers(10);

SELECT k, v FROM (SELECT k, v, k * 10 > 50 AND v > 0 AS c FROM t_04545_alias FINAL) WHERE c ORDER BY k;

SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT k, v FROM (SELECT k, v, k * 10 > 50 AND v > 0 AS c FROM t_04545_alias FINAL) WHERE c)
WHERE explain ILIKE '%Prewhere filter column:%';

DROP TABLE t_04545_alias;
