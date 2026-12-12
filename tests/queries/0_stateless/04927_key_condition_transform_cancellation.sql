-- Tags: no-parallel-replicas

DROP TABLE IF EXISTS t_key_transform_cancellation;

CREATE TABLE t_key_transform_cancellation (s String)
ENGINE = MergeTree
ORDER BY (
    editDistance(s, repeat('b', 20000))
    + editDistance(s, repeat('c', 20000))
    + editDistance(s, repeat('d', 20000))
    + editDistance(s, repeat('e', 20000))
    + editDistance(s, repeat('f', 20000))
    + editDistance(s, repeat('g', 20000))
    + editDistance(s, repeat('h', 20000))
    + editDistance(s, repeat('i', 20000))
);

INSERT INTO t_key_transform_cancellation VALUES ('z');

SELECT count() FROM t_key_transform_cancellation WHERE s = repeat('a', 20000)
SETTINGS max_execution_time = 0.1, timeout_overflow_mode = 'throw', optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0,
    log_comment = '04927_key_condition_transform_cancellation'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- The key expression has 15 function calls (8 editDistance and 7 plus). Planning must stop after the cancellation instead of running all of them.
SELECT ProfileEvents['FunctionExecute'] < 15
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04927_key_condition_transform_cancellation' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing');

DROP TABLE t_key_transform_cancellation;

CREATE TABLE t_key_transform_cancellation_lambda (s String)
ENGINE = MergeTree
ORDER BY arraySum(arrayMap(x ->
    editDistance(x, repeat('b', 20000))
    + editDistance(x, repeat('c', 20000))
    + editDistance(x, repeat('d', 20000))
    + editDistance(x, repeat('e', 20000))
    + editDistance(x, repeat('f', 20000))
    + editDistance(x, repeat('g', 20000))
    + editDistance(x, repeat('h', 20000))
    + editDistance(x, repeat('i', 20000)), [s]));

INSERT INTO t_key_transform_cancellation_lambda VALUES ('z');

SELECT count() FROM t_key_transform_cancellation_lambda WHERE s = repeat('a', 20000)
SETTINGS max_execution_time = 0.1, timeout_overflow_mode = 'throw', optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0,
    log_comment = '04927_key_condition_transform_cancellation_lambda'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['FunctionExecute'] < 15
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04927_key_condition_transform_cancellation_lambda' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing');

DROP TABLE t_key_transform_cancellation_lambda;

CREATE TABLE t_key_transform_cancellation_lazy (s String)
ENGINE = MergeTree
ORDER BY arraySum(arrayMap(x -> if(length(x) > 0,
    editDistance(x, repeat('b', 20000))
    + editDistance(x, repeat('c', 20000))
    + editDistance(x, repeat('d', 20000))
    + editDistance(x, repeat('e', 20000))
    + editDistance(x, repeat('f', 20000))
    + editDistance(x, repeat('g', 20000))
    + editDistance(x, repeat('h', 20000))
    + editDistance(x, repeat('i', 20000)), 0), [s]));

INSERT INTO t_key_transform_cancellation_lazy VALUES ('z');

SELECT count() FROM t_key_transform_cancellation_lazy WHERE s = repeat('a', 20000)
SETTINGS max_execution_time = 0.1, timeout_overflow_mode = 'throw', optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0,
    short_circuit_function_evaluation = 'enable', log_comment = '04927_key_condition_transform_cancellation_lazy'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['FunctionExecute'] < 15
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '04927_key_condition_transform_cancellation_lazy' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing');

DROP TABLE t_key_transform_cancellation_lazy;
