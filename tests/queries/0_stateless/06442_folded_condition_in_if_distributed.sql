-- The type of `if`, `multiIf` and `transform` over constant strings depends on whether their arguments are constants. The optimizer
-- finds that `ID = 'b' AND ID = 'a'` is always false, and a shard still has to find the same types as the initiator.

SET optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0, optimize_multiif_to_if = 1;
SET optimize_redundant_comparisons = 1, optimize_empty_string_comparisons = 0, optimize_min_equality_disjunction_chain_length = 3;

DROP TABLE IF EXISTS folded_condition;
CREATE TABLE folded_condition (ID String, c UInt8) ENGINE = MergeTree ORDER BY ID;
INSERT INTO folded_condition VALUES ('a', 1), ('b', 0), ('c', 1);

-- { echoOn }

-- https://github.com/ClickHouse/ClickHouse/issues/146275
SELECT if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('c', 'b') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('c', 'b') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- An empty intersection of a comparison and an `IN` list, as in 03113_analyzer_not_found_column_in_block_2.
SELECT multiIf(
        ((multiIf(ID = '' AND (ID = 'a' OR ID = 'c' OR ID = 'b'), 'a', 'x') AS y) = 'c')
        OR (multiIf(ID = '' AND (ID = 'a' OR ID = 'c' OR ID = 'b'), 'a', 'x') = 'b')
        OR (multiIf(ID = '' AND (ID = 'a' OR ID = 'c' OR ID = 'b'), 'a', 'x') = 'd'), 'test', 'x') AS r, count()
FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- Other functions with such a type.
SELECT multiIf(ID = 'b' AND ID = 'a', 'a', ID = 'c' AND ID = 'd', 'b', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT transform(ID = 'b' AND ID = 'a', [0, 1], ['p', 'q'], 'z') IN ('p', 'r') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- The constant is below other functions.
SELECT if(NOT (ID = 'b' AND ID = 'a'), 'a', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT if((ID = 'b' AND ID = 'a') OR (ID = 'c' AND ID = 'd'), 'a', 'x') IN ('x', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;
SELECT if((ID = 'b' AND ID = 'a') AND c, 'a', 'x') IN ('x', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- A branch, and not the condition, is made of the constant.
SELECT if(c, toString(ID = 'b' AND ID = 'a'), 'y') IN ('0', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- Always true.
SELECT if(c >= 0 AND c <= 255, 'a', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- The condition is also a key, and also a part of the filter.
WITH (ID = 'b' AND ID = 'a') AS f SELECT f, if(f, 'a', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY f, r;
WITH (ID = 'b' AND ID = 'a') AS f SELECT f, if(f, 'a', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) WHERE NOT f GROUP BY f, r;

-- A key and its copy inside `if` stay equal.
SELECT if((ID = 'b' AND ID = 'a') OR c, 'a', 'x') AS v FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY (ID = 'b' AND ID = 'a') OR c ORDER BY v;
WITH (ID = 'b' AND ID = 'a') AS f SELECT if(f, 'a', 'x') AS v, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY f;

-- A constant argument of a function stays a constant, also when it shares an expression with another argument.
SELECT transform(number, [number = 2 AND number = 3, 1], ['p', 'q'], 'z') FROM numbers(1);
SELECT transform(number, [0, 1], [toString(number = 2 AND number = 3), 'q'], 'z') FROM numbers(1);
WITH if(ID = 'b' AND ID = 'a', 'a', 'x') AS e SELECT e IN ('a', 'z') AS r, transform(c, [0, 1], [e, 'q'], 'z') AS t, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r, t ORDER BY t;
WITH if(ID = 'b' AND ID = 'a', 'a', if(ID = 'c' AND ID = 'd', 'b', 'x')) AS e SELECT e IN ('a', 'z') AS r, transform(c, [0, 1], [e, 'q'], 'z') AS t, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r, t ORDER BY t SETTINGS optimize_if_chain_to_multiif = 1;

-- The whole condition is a constant for a shard, which does not read `ID` then.
SELECT if((ID = 'b' AND ID = 'a') AND ID = 'c', 'a', 'x') IN ('a', 'z') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r;
SELECT ((ID = 'b' AND ID = 'a') AND ID = 'c') OR c AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r;

-- `optimize_if_chain_to_multiif` keeps the type of the chain, and a shard has to find that type too.
SELECT if(ID = 'b' AND ID = 'a', 'a', if(ID = 'c' AND ID = 'd', 'b', 'x')) IN ('a', 'b') AS r FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r SETTINGS optimize_if_chain_to_multiif = 1;
SELECT if(ID = 'b' AND ID = 'a', 'a', if(ID = 'a', 'b', 'x')) IN ('a', 'b') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS optimize_if_chain_to_multiif = 1;
SELECT if(ID = 'b', 'a', if(ID = 'a', 'b', 'x')) IN ('a', 'b') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS optimize_if_chain_to_multiif = 1;
SELECT if(ID = 'b', 'a', if(ID = 'a', 'b', NULL)) IN ('a', 'b') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r ORDER BY r SETTINGS optimize_if_chain_to_multiif = 1;

-- The settings of a subquery count, not the settings of the outer query.
SELECT * FROM (SELECT if(ID = 'b', 'a', if(ID = 'a', 'b', 'x')) IN ('a', 'b') AS r, count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) GROUP BY r SETTINGS optimize_if_chain_to_multiif = 1, optimize_if_transform_const_strings_to_lowcardinality = 1)
ORDER BY r SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 0;

-- A serialized plan has the types of the functions, and its receiver finds them again from the settings.
SELECT DISTINCT if(c = 2 AND c = 3, 'a', if(c = 4 AND c = 5, 'b', 'x')) AS r FROM folded_condition ORDER BY r
SETTINGS optimize_if_chain_to_multiif = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT DISTINCT if(c = 2, 'a', if(c = 0, 'b', NULL)) AS r FROM folded_condition ORDER BY r
SETTINGS optimize_if_transform_strings_to_enum = 1, optimize_if_chain_to_multiif = 1, optimize_if_transform_const_strings_to_lowcardinality = 1,
    make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT DISTINCT c FROM folded_condition WHERE toString(multiIf(c >= 0 AND c <= 255, 'a', c = 0, 'b', 'x')) != 'q' ORDER BY c
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT DISTINCT c FROM folded_condition WHERE if(c, toString(c = 2 AND c = 3), 'y') != 'q' ORDER BY c
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
-- Parallel replicas get a serialized plan too.
SELECT DISTINCT c FROM folded_condition WHERE if(c, toString(c = 2 AND c = 3), 'y') != 'q' ORDER BY c
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0, serialize_query_plan = 1, automatic_parallel_replicas_mode = 0;
SELECT DISTINCT c FROM folded_condition WHERE transform(c = 2 AND c = 3, [0, 1], ['p', 'q'], 'z') != 'q' ORDER BY c
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT DISTINCT r FROM (SELECT if(c, toString(c = 2 AND c = 3), 'y') AS r FROM folded_condition SETTINGS make_distributed_plan = 0) ORDER BY r
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
SELECT DISTINCT c FROM folded_condition WHERE if(materialize(0), toString(c = 2 AND c = 3), 'y') != 'q' ORDER BY c
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
-- `HAVING` with an aggregate function gets its value from the shards.
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) HAVING max(if(ID = 'b' AND ID = 'a', 'a', 'x') IN ('a', 'z')) = 0;
-- This table function does not resolve its last argument.
SELECT DISTINCT if(part_name = 'a' AND part_name = 'b', 'a', 'x') AS r FROM mergeTreeAnalyzeIndexes(currentDatabase(), folded_condition, if(ID = 'b' AND ID = 'a', 'a', 'x') = 'x')
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;

-- A filter gets a constant, also when it shares the expression with `if`.
SELECT count() > 0 FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 WITH (ID = 'b' AND ID = 'a') AS f SELECT if(f, 'a', 'x') FROM remote('127.0.0.{1,2}', currentDatabase(), folded_condition) WHERE f)
WHERE explain ILIKE '%if(materialize(0)%WHERE 0%';
-- And nothing changes in a query that is not distributed.
SELECT count() > 0 FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT if(ID = 'b' AND ID = 'a', 'a', 'x') FROM folded_condition)
WHERE explain ILIKE '%if(0,%' SETTINGS enable_parallel_replicas = 0;
-- In a filter also inside a function whose type does not depend on it.
SELECT count() > 0 FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT c FROM folded_condition WHERE if(c = 2 AND c = 3, 1, 0)) WHERE explain ILIKE '%WHERE if(0,%';
SELECT count() > 0 FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT c FROM folded_condition WHERE if(c = 2 AND c = 3, 'a', 'x') = 'a' SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 0)
WHERE explain ILIKE '%WHERE equals(if(0,%';
-- So a source without an index is not read.
SELECT count() FROM numbers(100000000) WHERE if(number = 2 AND number = 3, 1, 0) SETTINGS max_rows_to_read = 1000;
SELECT count() FROM numbers(100000000) WHERE if(number = 2 AND number = 3, 1, 0) SETTINGS max_rows_to_read = 1000, optimize_if_transform_const_strings_to_lowcardinality = 0;
SELECT count() FROM numbers(100000000) WHERE if(number = 2 AND number = 3, toString(number), 'x') = 'a' SETTINGS max_rows_to_read = 1000;
SELECT count() FROM remote('127.0.0.{1,2}', numbers(100000000)) WHERE if(number = 2 AND number = 3, 'a', 'x') = 'a' SETTINGS max_rows_to_read = 1000;
SELECT if(number = 2 AND number = 3, 'a', 'x') FROM numbers(100000000) HAVING if(number = 4 AND number = 5, 1, 0) SETTINGS max_rows_to_read = 1000;
SELECT if(number = 2 AND number = 3, 'a', 'x') FROM remote('127.0.0.{1,2}', numbers(100000000)) HAVING if(number = 4 AND number = 5, 1, 0) SETTINGS max_rows_to_read = 1000;
SELECT if(number = 2 AND number = 3, 'a', 'x') AS e FROM remote('127.0.0.{1,2}', numbers(100000000)) HAVING e = 'a' AND number > 5 SETTINGS max_rows_to_read = 1000;
SELECT if(number = 2 AND number = 3, 'a', 'x') AS e FROM numbers(100000000) WHERE e = 'a'
SETTINGS max_rows_to_read = 1000, make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0;
-- The type does not depend on these conditions, so they are constants, and the other branch is not evaluated.
SELECT if(number = 2 AND number = 3, throwIf(number = 0), 7) FROM numbers(1) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT if(number = 2 AND number = 3, toString(throwIf(number = 0)), 'x') FROM numbers(1) SETTINGS short_circuit_function_evaluation = 'disable';

-- { echoOff }

DROP TABLE folded_condition;
