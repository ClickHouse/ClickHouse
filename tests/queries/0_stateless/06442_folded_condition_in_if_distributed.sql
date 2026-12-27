-- The type of `if`, `multiIf` and `transform` over constant strings depends on whether their arguments are constants. The optimizer
-- finds that `ID = 'b' AND ID = 'a'` is always false, and a shard still has to use the type of the initiator in the name of an `IN` set.

SET optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0, optimize_multiif_to_if = 1, optimize_if_chain_to_multiif = 0;
SET optimize_redundant_comparisons = 1, optimize_empty_string_comparisons = 0, optimize_min_equality_disjunction_chain_length = 3;

DROP TABLE IF EXISTS folded_condition;
CREATE TABLE folded_condition (ID String, c UInt8) ENGINE = MergeTree ORDER BY ID;
INSERT INTO folded_condition VALUES ('a', 1), ('b', 0), ('c', 1);

-- { echoOn }

-- https://github.com/ClickHouse/ClickHouse/issues/147335
SELECT arrayJoin([if(number = 2 AND number = 3, 'a', 'x')]) IN ('x', 'z') AS r FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY r ORDER BY r;
SELECT e IN ('x', 'z') AS r FROM remote('127.0.0.{1,2}', numbers(3)) ARRAY JOIN [if(number = 2 AND number = 3, 'a', 'x')] AS e GROUP BY r ORDER BY r;
-- https://github.com/ClickHouse/ClickHouse/issues/146275
SELECT if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('c', 'b') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;

-- The optimizer makes an `IN` from the `OR`.
SELECT y = 'c' OR y = 'b' OR y = 'x' OR c = 5 AS r, if(ID = 'b' AND ID = 'a', 'a', 'x') AS y FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r, y;

-- Other functions with such a type.
SELECT multiIf(ID = 'b' AND ID = 'a', 'a', ID = 'c' AND ID = 'd', 'b', 'x') IN ('a', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT transform(ID = 'b' AND ID = 'a', [0, 1], ['p', 'q'], 'z') IN ('p', 'r') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT if(ID = 'b' AND ID = 'a', 'a', NULL) IN ('a', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;

-- The constant is below other functions, or it is always true, or it is in a branch.
SELECT if(NOT (ID = 'b' AND ID = 'a'), 'a', 'x') NOT IN ('a', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT if((ID = 'b' AND ID = 'a') OR (ID = 'c' AND ID = 'd'), 'a', 'x') IN ('x', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT if(c >= 0 AND c <= 255, 'a', 'x') IN ('a', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT if(c, toString(ID = 'b' AND ID = 'a'), 'y') IN ('0', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- The type of other functions of a `LowCardinality` column also depends on whether the other arguments are constants.
SELECT concat(toLowCardinality(ID), toString(ID = 'b' AND ID = 'a')) IN ('a0', 'b0') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT DISTINCT toLowCardinality(c) + (ID = 'b' AND ID = 'a') IN (1, 2) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) ORDER BY r;
SELECT length(if(ID = 'b' AND ID = 'a', 'a', 'x')) IN (1, 2) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;

-- Functions can return types that `CAST` does not allow by default.
SELECT toLowCardinality(c + (ID = 'b' AND ID = 'a')) IN (1, 2) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS allow_suspicious_low_cardinality_types = 0;
SELECT (toLowCardinality(c + (ID = 'b' AND ID = 'a')), ID) IN ((1, 'a'), (2, 'b')) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS allow_suspicious_low_cardinality_types = 0;
SELECT toFixedString(concat(ID, toString(ID = 'b' AND ID = 'a')), 300) IN ('a0', 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS allow_suspicious_fixed_string_types = 0;

-- `if` is below other functions.
SELECT concat(if(ID = 'b' AND ID = 'a', 'a', 'x'), 'q') IN ('xq', 'b') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT (if(ID = 'b' AND ID = 'a', 'a', 'x'), ID) IN (('x', 'a'), ('x', 'b')) AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT DISTINCT arrayExists(e -> if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('x', 'y'), [ID]) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition);

-- `IN` is not in a key.
SELECT countIf(if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('x', 'z')) FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition);
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) HAVING max(if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z')) = 0;
SELECT ID, row_number() OVER (PARTITION BY if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z') ORDER BY ID) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) ORDER BY ID, r;

-- The left argument is a key.
SELECT concat(if(ID = 'b' AND ID = 'a', 'a', 'x'), 'q') IN ('xq', 'b') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY concat(if(ID = 'b' AND ID = 'a', 'a', 'x'), 'q');
SELECT (if(ID = 'b' AND ID = 'a', 'a', 'x'), ID) IN (('x', 'a'), ('x', 'b')) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY ((if(ID = 'b' AND ID = 'a', 'a', 'x'), ID), c) ORDER BY r;

-- A filter does not change, also when it shares the expression with a key, so it can use the primary key.
WITH if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z') AS r SELECT r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) WHERE NOT r GROUP BY r;
SELECT count() > 0 FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    WITH if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z') AS r SELECT r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) WHERE NOT r GROUP BY r)
WHERE explain ILIKE '%SELECT in(toLowCardinality(if(0,%WHERE not(in(if(0,%GROUP BY in(toLowCardinality(if(0,%';
SELECT ID FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) WHERE (if(ID = 'b' AND ID = 'a', 'a', 'x'), ID) IN (('x', 'b'), ('y', 'c')) SETTINGS force_primary_key = 1;

-- Nothing changes if the query is not distributed.
SELECT count() FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z') FROM folded_condition SETTINGS enable_parallel_replicas = 0) WHERE explain ILIKE '%toLowCardinality(%';

-- An `if` with a folded condition is still a constant for the functions that need one.
SELECT concatWithSeparator(if(ID = 'b' AND ID = 'a', ',', ';'), ID, 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT DISTINCT transform(c, [0, 1], [if(c = 5 OR (ID = 'b' AND ID = 'a'), 'b', if((ID = 'b' AND ID = 'a') OR c = 2, 'b', 'b')), 'q'], 'z') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) ORDER BY r;

-- A serialized plan has the types of the functions, and an always false filter skips the reading.
SELECT DISTINCT * FROM (SELECT if(c = 1, 'a', if(c = 2, 'b', 'x')) AS r FROM folded_condition
    SETTINGS optimize_if_chain_to_multiif = 1, optimize_if_transform_const_strings_to_lowcardinality = 1) ORDER BY r
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, optimize_if_transform_const_strings_to_lowcardinality = 0;
SELECT DISTINCT * FROM (SELECT if(c = 1 AND c = 2, 'a', 'x') AS r FROM folded_condition SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1) ORDER BY r
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, optimize_if_transform_const_strings_to_lowcardinality = 0;
SELECT number FROM numbers(100000000) HAVING if(number = 4 AND number = 5, toString(number), toString(number = 6 AND number = 7)) = 'a'
SETTINGS max_rows_to_read = 1000, make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(100000000)) WHERE if(number = 2 AND number = 3, 'a', 'x') IN ('a', 'z') SETTINGS max_rows_to_read = 1000;
SELECT if(number = 2 AND number = 3, 'a', 'x') IN ('a', 'z') AS e FROM remote('127.0.0.{1,2}', numbers(100000000)) HAVING e SETTINGS max_rows_to_read = 1000;

-- { echoOff }

DROP TABLE folded_condition;
