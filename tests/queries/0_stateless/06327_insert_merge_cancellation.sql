-- The INSERT merges many rows of one key whose aggregate states are large, in one call of the merging algorithm;
-- it must stop on max_execution_time inside that merge.
DROP TABLE IF EXISTS t_aggregating_merge_cancel;
DROP TABLE IF EXISTS t_summing_merge_cancel;
CREATE TABLE t_aggregating_merge_cancel (k UInt8, s AggregateFunction(uniqExact, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE t_summing_merge_cancel (k UInt8, s AggregateFunction(uniqExact, UInt64)) ENGINE = SummingMergeTree ORDER BY k;
SET optimize_on_insert = 1, max_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0,
    max_insert_threads = 1, async_insert = 0, timeout_overflow_mode = 'throw';
INSERT INTO t_aggregating_merge_cancel SELECT 0, (SELECT uniqExactState(number) FROM numbers(400000)) FROM numbers(1000000) SETTINGS max_execution_time = 2; -- { serverError TIMEOUT_EXCEEDED }
INSERT INTO t_summing_merge_cancel SELECT 0, (SELECT uniqExactState(number) FROM numbers(400000)) FROM numbers(1000000) SETTINGS max_execution_time = 2; -- { serverError TIMEOUT_EXCEEDED }
SYSTEM FLUSH LOGS query_log;
-- Both INSERTs stopped inside the insert merge, not before it.
SELECT count() FROM system.query_log WHERE current_database = currentDatabase() AND type = 'ExceptionWhileProcessing'
    AND query_kind = 'Insert' AND ProfileEvents['MergeTreeDataWriterMergingBlocksMicroseconds'] > 0;
SELECT count() FROM t_aggregating_merge_cancel;
SELECT count() FROM t_summing_merge_cancel;
DROP TABLE t_aggregating_merge_cancel;
DROP TABLE t_summing_merge_cancel;
