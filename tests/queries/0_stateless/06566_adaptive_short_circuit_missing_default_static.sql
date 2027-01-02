-- A `DEFAULT` expression filled by a read of a part without its column is the table metadata: it keeps the static
-- short-circuit schedule, also for the lambdas inside it, regardless of `enable_adaptive_short_circuit_lazy_execution`
-- of the query or of the storage context which the read uses to build the expression.

DROP TABLE IF EXISTS default_read_adaptive;

CREATE TABLE default_read_adaptive (arr Array(String)) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO default_read_adaptive
SELECT arrayMap(i -> if((number * 10 + i) % 100 = 0, '', concat(if(i % 2 = 0, 'a', 'b'), toString(number))), range(10))
FROM numbers(100000)
SETTINGS max_threads = 1, max_insert_threads = 1, max_block_size = 1000000, min_insert_block_size_rows = 1000000,
    min_insert_block_size_bytes = 0, compile_expressions = 0;

ALTER TABLE default_read_adaptive ADD COLUMN matches UInt64 DEFAULT arrayCount(x -> and(x != '', startsWith(x, 'a')), arr);

SELECT sum(matches) FROM default_read_adaptive
SETTINGS max_threads = 1, max_block_size = 8192, compile_expressions = 0,
    enable_adaptive_short_circuit_lazy_execution = 0, log_comment = '06566_disabled';

SELECT sum(matches) FROM default_read_adaptive
SETTINGS max_threads = 1, max_block_size = 8192, compile_expressions = 0,
    enable_adaptive_short_circuit_lazy_execution = 1, log_comment = '06566_enabled';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AdaptiveShortCircuitEagerExecutions']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06566_%'
ORDER BY log_comment;

DROP TABLE default_read_adaptive;
