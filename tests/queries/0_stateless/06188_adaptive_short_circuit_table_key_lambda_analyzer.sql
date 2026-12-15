-- A lambda inside a table key keeps the static short-circuit schedule, like the key expression around it: the key
-- is analyzed once, with the settings of the context which loaded the table, and then executed by every merge,
-- regardless of the query which caused the merge. The key is analyzed by the Analyzer here (not by `ActionsVisitor`),
-- and its lambda body is built by `PlannerActionsVisitor`, which must not make it adaptive either.
-- With the default `short_circuit_function_evaluation = 'enable'`, `startsWith` is lazy in `and`, and since almost all
-- strings are not empty, the adaptive schedule would switch it to eager execution during the merge.
-- `AdaptiveShortCircuitEagerExecutions` counts those switches, so it must stay zero for the merge.

DROP TABLE IF EXISTS t_adaptive_key_lambda_analyzer;

CREATE TABLE t_adaptive_key_lambda_analyzer (arr Array(String))
ENGINE = MergeTree
ORDER BY arrayCount(x -> and(x != '', startsWith(x, 'a')), arr)
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

SYSTEM STOP MERGES t_adaptive_key_lambda_analyzer;

INSERT INTO t_adaptive_key_lambda_analyzer
SELECT arrayMap(i -> if((number * 10 + i) % 100 = 0, '', concat(if(i % 2 = 0, 'a', 'b'), toString(number))), range(10))
FROM numbers(100000)
SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

SYSTEM START MERGES t_adaptive_key_lambda_analyzer;
OPTIMIZE TABLE t_adaptive_key_lambda_analyzer FINAL;

SELECT count(), sum(arrayCount(x -> and(x != '', startsWith(x, 'a')), arr)) FROM t_adaptive_key_lambda_analyzer;

SYSTEM FLUSH LOGS part_log;

SELECT count() > 0, sum(ProfileEvents['AdaptiveShortCircuitEagerExecutions'])
FROM system.part_log
WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 't_adaptive_key_lambda_analyzer' AND event_type = 'MergeParts';

DROP TABLE t_adaptive_key_lambda_analyzer;
