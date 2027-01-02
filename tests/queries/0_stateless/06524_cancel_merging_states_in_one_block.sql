-- A query must stop at `max_execution_time` between two merges of aggregate function states, not only after the last one.
-- In the first three queries `ARRAY JOIN` of one row gives one block, whatever `max_block_size` is, and all its rows share one state.
-- `TIMEOUT_EXCEEDED` alone does not show that the query stopped in time, so its duration is checked too.

DROP TABLE IF EXISTS states;
CREATE TABLE states (k UInt8, s AggregateFunction(sumMap, Array(UInt32), Array(UInt64))) ENGINE = MergeTree ORDER BY k;
INSERT INTO states SELECT 1, sumMapState(range(20000)::Array(UInt32), range(20000)::Array(UInt64));

-- Rows are added in longer parts while they are cheap, such as the first rows here. The large merges after them must not wait for a long part:
-- without a limit, a part would have 32768 rows by then.
SELECT 'cancelled merges', sumMapMergeIf(s, i >= 32768) FROM states ARRAY JOIN range(100000) AS i FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

SELECT 'cancelled merges', i % 2 AS g, sumMapMerge(s) FROM states ARRAY JOIN range(65409) AS i GROUP BY g FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- `AggregatingInOrderTransform`
SELECT 'cancelled merges', k, sumMapMerge(s) FROM states ARRAY JOIN range(65409) AS i GROUP BY k FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw', optimize_aggregation_in_order = 1; -- { serverError TIMEOUT_EXCEEDED }

-- The adaptive aggregation stages the rows and merges their states after reading. The intervals come in descending order,
-- so each merge into the sorted intervals of `intervalLengthSum` moves all of them.
SELECT 'cancelled merges', intDiv(number, 1000000000) AS k, intervalLengthSumMerge(arrayReduce('intervalLengthSumState', [300000 - number], [300001 - number]))
FROM numbers(300000) GROUP BY k FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 3, timeout_overflow_mode = 'throw', enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 0,
    adaptive_aggregator_disable_thaw = 1; -- { serverError TIMEOUT_EXCEEDED }

DROP TABLE states;

SYSTEM FLUSH LOGS query_log;

-- One row per query, in the order above.
SELECT query_duration_ms < 30000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type != 'QueryStart'
    AND query LIKE '%SELECT \'cancelled merges\'%' AND query NOT LIKE '%query_log%'
ORDER BY event_time_microseconds;
