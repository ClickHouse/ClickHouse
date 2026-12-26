-- A part of the heavy first argument of `and` that is shared with another expression only through a branch of `if` stays lazily
-- executed even if the original order is restored, so the heavy argument is still moved behind the cheap one.
SELECT if(number % 2 = 0, isValidUTF8(repeat(toString(number), 10)), 0) AND number < 1000,
    if(number % 3 = 0, length(repeat(toString(number), 10)), 0)
FROM numbers(10000)
SETTINGS short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 0, compile_expressions = 0,
    max_threads = 1, max_block_size = 1000, log_comment = '06389_branch_0'
FORMAT Null;
SELECT if(number % 2 = 0, isValidUTF8(repeat(toString(number), 10)), 0) AND number < 1000,
    if(number % 3 = 0, length(repeat(toString(number), 10)), 0)
FROM numbers(10000)
SETTINGS short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 1, compile_expressions = 0,
    max_threads = 1, max_block_size = 1000, log_comment = '06389_branch_1'
FORMAT Null;

-- A part shared by both branches of `if` is executed on all rows after the restore, so the original order is kept.
SELECT if(number % 2 = 0, isValidUTF8(repeat(toString(number), 10)), length(repeat(toString(number), 10)) > 15) AND number < 1000,
    if(number % 3 = 0, length(repeat(toString(number), 10)), 0)
FROM numbers(10000)
SETTINGS short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 0, compile_expressions = 0,
    max_threads = 1, max_block_size = 1000, log_comment = '06389_both_branches_0'
FORMAT Null;
SELECT if(number % 2 = 0, isValidUTF8(repeat(toString(number), 10)), length(repeat(toString(number), 10)) > 15) AND number < 1000,
    if(number % 3 = 0, length(repeat(toString(number), 10)), 0)
FROM numbers(10000)
SETTINGS short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 1, compile_expressions = 0,
    max_threads = 1, max_block_size = 1000, log_comment = '06389_both_branches_1'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;
SELECT
    substring(log_comment, 1, length(log_comment) - 2) AS name,
    countIf(endsWith(log_comment, '_0')) AS runs_without_reordering,
    countIf(endsWith(log_comment, '_1')) AS runs_with_reordering,
    sign(toInt64(anyIf(ProfileEvents['FunctionExecute'], endsWith(log_comment, '_1')))
        - toInt64(anyIf(ProfileEvents['FunctionExecute'], endsWith(log_comment, '_0')))) AS function_executions_difference,
    anyIf(ProfileEvents['ShortCircuitArgumentsReordered'], endsWith(log_comment, '_1')) > 0 AS reordered
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND match(log_comment, '^06389_[a-z_]+_[01]$')
GROUP BY name
ORDER BY name;
