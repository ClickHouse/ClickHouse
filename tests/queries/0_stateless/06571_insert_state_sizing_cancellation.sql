-- All rows of the block point to one large aggregate state, and the writer serializes it for every row to choose the index
-- granularity. The INSERT must stop on max_execution_time inside that pass.

DROP TABLE IF EXISTS t_state_sizing_cancel;
CREATE TABLE t_state_sizing_cancel (id UInt64, s AggregateFunction(uniqExact, UInt64)) ENGINE = MergeTree ORDER BY id;

SET max_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_threads = 1,
    async_insert = 0, timeout_overflow_mode = 'throw';

INSERT INTO t_state_sizing_cancel SELECT number, (SELECT uniqExactState(number) FROM numbers(400000)) FROM numbers(1000000)
    SETTINGS max_execution_time = 3; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- The INSERT stopped inside the part writer, not before it.
SELECT count() FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'ExceptionWhileProcessing' AND query_kind = 'Insert'
    AND ProfileEvents['MergeTreeDataWriterBlocks'] > 0;

SELECT count() FROM t_state_sizing_cancel;

DROP TABLE t_state_sizing_cancel;
