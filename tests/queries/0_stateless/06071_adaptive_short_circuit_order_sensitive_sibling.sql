-- A short-circuit function executes its eager arguments before the lazy ones. If a later argument that cannot throw
-- (`not(b)`, `b = 1`) were switched to eager execution, an earlier argument with a function that depends on the rows it is
-- executed on (`rowNumberInAllBlocks`) would be executed only on the rows that passed the later one, which changes the
-- result. Such an argument must keep the lazy execution, so the adaptive result is the same as the static one.

SET short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0,
    compile_expressions = 0, compile_aggregate_expressions = 0, max_threads = 1, max_block_size = 8192;

CREATE TABLE t (ok UInt8, z UInt8, b UInt8) ENGINE = Memory;
INSERT INTO t SELECT 1, 0, number % 2 FROM numbers(1000000)
SETTINGS max_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

SELECT sum(and(ok, rowNumberInAllBlocks() % 2 = 0, not(b))) FROM t SETTINGS enable_adaptive_short_circuit_lazy_execution = 0;
SELECT sum(and(ok, rowNumberInAllBlocks() % 2 = 0, not(b))) FROM t SETTINGS enable_adaptive_short_circuit_lazy_execution = 1;

SELECT sum(or(z, rowNumberInAllBlocks() % 2 = 0, b = 1)) FROM t SETTINGS enable_adaptive_short_circuit_lazy_execution = 0;
SELECT sum(or(z, rowNumberInAllBlocks() % 2 = 0, b = 1)) FROM t SETTINGS enable_adaptive_short_circuit_lazy_execution = 1;

DROP TABLE t;

-- An earlier argument that can throw must not be executed on fewer rows either: `intDiv(10, d)` throws on a row that
-- `startsWith(s, 'a')` filters out, so if `startsWith` were switched to eager execution, the exception would be skipped.
SET short_circuit_function_evaluation = 'enable';

CREATE TABLE t2 (ok UInt8, d UInt8, s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t2 SELECT 1, if(number < 100000, 1, if(number % 100 = 0, 0, 1)), if(number % 100 = 0, repeat('b', 64), repeat('a', 64))
FROM numbers(200000)
SETTINGS max_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

SELECT sum(and(ok, intDiv(10, d) > 0, startsWith(s, 'a'))) FROM t2 SETTINGS enable_adaptive_short_circuit_lazy_execution = 0; -- { serverError ILLEGAL_DIVISION }
SELECT sum(and(ok, intDiv(10, d) > 0, startsWith(s, 'a'))) FROM t2 SETTINGS enable_adaptive_short_circuit_lazy_execution = 1; -- { serverError ILLEGAL_DIVISION }

DROP TABLE t2;
