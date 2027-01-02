-- An adaptive `ExpressionActions` is cloned for every stream of a multi-stream filter after the first one.
-- The clone must copy the already analyzed actions: the DAG of the original already contains JIT-compiled
-- functions (here, the fused `greater(divide(toFloat64(number), 2), 3)` with a single input), and analyzing
-- it again passed the arguments of the fused function to its nested functions, so `divide` read past the end
-- of its argument list.

SET short_circuit_function_evaluation = 'force_enable', max_threads = 4, max_block_size = 1000;
SET compile_expressions = 1, min_count_to_compile_expression = 0;

SELECT count(), sum(number) FROM numbers_mt(100000)
WHERE number % 3 > 0 AND toFloat64(number) / 2 > 3 AND toString(number) LIKE '%7%'
SETTINGS enable_adaptive_short_circuit_lazy_execution = 1;

SELECT count(), sum(number) FROM numbers_mt(100000)
WHERE number % 3 > 0 AND toFloat64(number) / 2 > 3 AND toString(number) LIKE '%7%'
SETTINGS enable_adaptive_short_circuit_lazy_execution = 0;
