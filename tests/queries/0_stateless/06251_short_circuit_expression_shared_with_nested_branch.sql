-- Random settings limits: optimize_if_chain_to_multiif=(0, 0)

-- An expression used in a branch of `if` and inside a lazily executed argument of a nested short-circuit function
-- in another branch is executed only on the rows where it is needed.
SELECT if(number = 1, intDiv(10, number), if(number = 2, intDiv(10, number), 0)) FROM numbers(3);
SELECT if(number = 1, intDiv(10, number), if(number = 2, intDiv(10, number), 0)) FROM numbers(3) SETTINGS short_circuit_function_evaluation = 'force_enable';

-- Other nested short-circuit functions.
SELECT if(number = 1, intDiv(10, number), (number = 2) AND (intDiv(10, number) > 0)) FROM numbers(3);
SELECT if(number = 1, intDiv(10, number), (number != 2) OR (intDiv(10, number) > 0)) FROM numbers(3);
SELECT if(number = 1, intDiv(10, number), multiIf(number = 2, intDiv(10, number), number = 3, 1, 0)) FROM numbers(4);
SELECT multiIf(number = 1, intDiv(10, number), if(number = 2, intDiv(10, number), 0)) FROM numbers(3) SETTINGS optimize_multiif_to_if = 0;
SELECT if(number = 1, intDiv(10, number), ifNull(if(number = 2, NULL, 7), intDiv(10, number))) FROM numbers(3);

-- Other positions of the shared expression.
SELECT if(number != 1, if(number = 2, intDiv(10, number), 0), intDiv(10, number)) FROM numbers(3);
SELECT if(number = 1, intDiv(10, number), if(number = 2, intDiv(10, number) + 1, 0)) FROM numbers(3);
SELECT if(number = 1, intDiv(10, number), if(number = 2, 0, if(number = 3, intDiv(10, number), 0))) FROM numbers(4);
SELECT if(number = 1, intDiv(10, number), if(number = 2, intDiv(10, number), 0)) AS a, if(number = 2, intDiv(10, number), 0) AS b FROM numbers(3);
SELECT number FROM numbers(3) WHERE if(number = 1, intDiv(10, number) = 10, if(number = 2, intDiv(10, number) = 5, 0)) ORDER BY number;

-- An expression needed on all rows, here through the condition of the nested `if`, is still executed once.
SELECT if(number % 2 = 0, intDiv(1000, number + 1), if(intDiv(1000, number + 1) > 10, 1, 2)) FROM numbers(1000)
SETTINGS short_circuit_function_evaluation = 'enable', compile_expressions = 0, max_threads = 1, max_block_size = 65536,
    log_comment = '06251_short_circuit_expression_shared_with_nested_branch_enable' FORMAT Null;
SELECT if(number % 2 = 0, intDiv(1000, number + 1), if(intDiv(1000, number + 1) > 10, 1, 2)) FROM numbers(1000)
SETTINGS short_circuit_function_evaluation = 'disable', compile_expressions = 0, max_threads = 1, max_block_size = 65536,
    log_comment = '06251_short_circuit_expression_shared_with_nested_branch_disable' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT maxIf(ProfileEvents['FunctionExecute'], log_comment = '06251_short_circuit_expression_shared_with_nested_branch_enable')
    = maxIf(ProfileEvents['FunctionExecute'], log_comment = '06251_short_circuit_expression_shared_with_nested_branch_disable')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06251_short_circuit_expression_shared_with_nested_branch_enable', '06251_short_circuit_expression_shared_with_nested_branch_disable');
