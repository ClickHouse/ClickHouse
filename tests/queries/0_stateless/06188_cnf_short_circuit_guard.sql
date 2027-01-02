-- Random settings limits: query_plan_merge_filters=(1, None)

-- The conversion to CNF must not run a function that can throw on rows that the conditions written before it exclude (#136417).
-- Each query is followed by the same query with `convert_query_to_cnf = 0`.
-- The atoms of the CNF are ordered by their tree hash, which includes the database of an ordinary table,
-- so a temporary table keeps the order the same in every run.

CREATE TEMPORARY TABLE data (id UInt8, x Int32, s String) ENGINE = Memory;
INSERT INTO data VALUES (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false');

SELECT 'the query from the issue';
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1) ORDER BY id
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1) ORDER BY id
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';

SELECT 'default short-circuit evaluation';
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1 AND throwIf(x = 42, 'b2') = 0) ORDER BY id
SETTINGS convert_query_to_cnf = 1;
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1 AND throwIf(x = 42, 'b2') = 0) ORDER BY id
SETTINGS convert_query_to_cnf = 0;

SELECT 'a later conjunct of the top-level AND';
-- `values` has no PREWHERE, which runs all conjuncts in one step with `enable_multiple_prewhere_read_steps = 0`.
SELECT id FROM values('id UInt8, x Int32, s String', (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false')) WHERE x != 0 AND intDiv(10, x) > 1 ORDER BY id
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'disable';
SELECT id FROM values('id UInt8, x Int32, s String', (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false')) WHERE x != 0 AND intDiv(10, x) > 1 ORDER BY id
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'disable';
SELECT id FROM values('id UInt8, x Int32, s String', (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false')) WHERE s = 'true' AND toBool(s) ORDER BY id
SETTINGS convert_query_to_cnf = 1;
SELECT id FROM values('id UInt8, x Int32, s String', (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false')) WHERE s = 'true' AND toBool(s) ORDER BY id
SETTINGS convert_query_to_cnf = 0;

SELECT 'HAVING';
SELECT x FROM data GROUP BY x HAVING (x != 0 AND intDiv(10, x) > 1) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT x FROM data GROUP BY x HAVING (x != 0 AND intDiv(10, x) > 1) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';

SELECT 'a nondeterministic function in the first conjunct';
SELECT number FROM numbers(10) WHERE (blockSize() = 10 AND number < 3) OR number >= 7 ORDER BY number
SETTINGS convert_query_to_cnf = 1, max_block_size = 100, max_threads = 1;
SELECT number FROM numbers(10) WHERE (blockSize() = 10 AND number < 3) OR number >= 7 ORDER BY number
SETTINGS convert_query_to_cnf = 0, max_block_size = 100, max_threads = 1;

SELECT 'a logical function on Dynamic and Variant';
CREATE TEMPORARY TABLE typed (x UInt8, d Dynamic, v Variant(String, UInt8)) ENGINE = Memory;
INSERT INTO typed VALUES (0, 'bad', 'bad'), (1, 0, 0::UInt8);
SELECT x FROM typed WHERE (x = 1 AND NOT d) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT x FROM typed WHERE (x = 1 AND NOT d) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';
SELECT x FROM typed WHERE (x = 1 AND NOT v) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT x FROM typed WHERE (x = 1 AND NOT v) OR x = 0 ORDER BY x
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';
TRUNCATE TABLE typed;
INSERT INTO typed VALUES (0, 0, 0::UInt8), (1, 1, 1::UInt8);
SELECT x FROM typed WHERE NOT NOT d ORDER BY x SETTINGS convert_query_to_cnf = 1;
SELECT x FROM typed WHERE NOT NOT d ORDER BY x SETTINGS convert_query_to_cnf = 0;
SELECT x FROM typed WHERE NOT NOT v ORDER BY x SETTINGS convert_query_to_cnf = 1;
SELECT x FROM typed WHERE NOT NOT v ORDER BY x SETTINGS convert_query_to_cnf = 0;
DROP TEMPORARY TABLE typed;

DROP TEMPORARY TABLE data;
-- Parallel replicas cannot read a temporary MergeTree table, the replicas do not receive it (#74229).
SET enable_parallel_replicas = 0;
CREATE TEMPORARY TABLE data (id UInt8, x Int32, s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO data VALUES (1, -3, 'bad'), (2, 0, 'true'), (3, 5, 'false');

SELECT 'MergeTree, WHERE';
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1) ORDER BY id
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT id FROM data WHERE (x >= 0 AND throwIf(x < 0, 'boom') = 0) OR (x < -1) ORDER BY id
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';

SELECT 'MergeTree, PREWHERE';
SELECT id FROM data PREWHERE (x != 0 AND intDiv(10, x) > 1) OR x = 0 ORDER BY id
SETTINGS convert_query_to_cnf = 1, short_circuit_function_evaluation = 'force_enable';
SELECT id FROM data PREWHERE (x != 0 AND intDiv(10, x) > 1) OR x = 0 ORDER BY id
SETTINGS convert_query_to_cnf = 0, short_circuit_function_evaluation = 'force_enable';

DROP TEMPORARY TABLE data;
