-- The table key expressions keep the static short-circuit schedule even with `enable_adaptive_short_circuit_lazy_execution`,
-- and so do the lambdas inside them: they are analyzed once with the settings of the context which created the table,
-- and then executed by every insert and merge, regardless of the settings of the query which caused them.
-- `AdaptiveShortCircuitEagerExecutions` counts the actions which the adaptive schedule executed eagerly, so it must
-- stay zero both for the insert, which evaluates the sorting key, and for the merge.

SET short_circuit_function_evaluation = 'force_enable';
SET enable_adaptive_short_circuit_lazy_execution = 1;
SET compile_expressions = 0;

DROP TABLE IF EXISTS t_adaptive_key_lambda;

CREATE TABLE t_adaptive_key_lambda (b UInt8, arr Array(UInt8))
ENGINE = MergeTree
ORDER BY arrayCount(x -> if(x, and(x, b), 0), arr)
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

SYSTEM STOP MERGES t_adaptive_key_lambda;

INSERT INTO t_adaptive_key_lambda SELECT number % 3 != 0, arrayMap(i -> toUInt8((number + i) % 5 != 0), range(10)) FROM numbers(100000)
SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

SYSTEM START MERGES t_adaptive_key_lambda;
OPTIMIZE TABLE t_adaptive_key_lambda FINAL;

SELECT count(), sum(b), sum(length(arr)) FROM t_adaptive_key_lambda;

SYSTEM FLUSH LOGS query_log, part_log;

SELECT 'insert', count(), sum(ProfileEvents['AdaptiveShortCircuitEagerExecutions'])
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND query_kind = 'Insert' AND has(tables, currentDatabase() || '.t_adaptive_key_lambda');

SELECT 'merge', count() > 0, sum(ProfileEvents['AdaptiveShortCircuitEagerExecutions'])
FROM system.part_log
WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 't_adaptive_key_lambda' AND event_type = 'MergeParts';

DROP TABLE t_adaptive_key_lambda;
