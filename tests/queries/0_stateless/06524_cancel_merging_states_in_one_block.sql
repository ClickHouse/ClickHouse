-- A query must stop at `max_execution_time` between the merges of the aggregate function states of one block.
-- `ARRAY JOIN` of one row gives one block, whatever `max_block_size` is, and all its rows share one state.
-- `TIMEOUT_EXCEEDED` alone does not show that the query stopped in time, so its duration is checked too.

DROP TABLE IF EXISTS states;
CREATE TABLE states (k UInt8, s AggregateFunction(sumMap, Array(UInt32), Array(UInt64))) ENGINE = MergeTree ORDER BY k;
INSERT INTO states SELECT 1, sumMapState(range(100000)::Array(UInt32), range(100000)::Array(UInt64));

SELECT 'cancelled merges', sumMapMerge(s) FROM states ARRAY JOIN range(65409) AS i FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

SELECT 'cancelled merges', i % 2 AS g, sumMapMerge(s) FROM states ARRAY JOIN range(65409) AS i GROUP BY g FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- `AggregatingInOrderTransform`
SELECT 'cancelled merges', k, sumMapMerge(s) FROM states ARRAY JOIN range(65409) AS i GROUP BY k FORMAT Null
SETTINGS max_threads = 1, max_execution_time = 1, timeout_overflow_mode = 'throw', optimize_aggregation_in_order = 1; -- { serverError TIMEOUT_EXCEEDED }

DROP TABLE states;

SYSTEM FLUSH LOGS query_log;

-- One row per query, in the order above.
SELECT query_duration_ms < 30000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type != 'QueryStart'
    AND query LIKE '%SELECT \'cancelled merges\'%' AND query NOT LIKE '%query_log%'
ORDER BY event_time_microseconds;
