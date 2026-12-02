-- `aggregation_in_order_max_block_bytes` limits the memory of the aggregate states accumulated by an aggregation in order,
-- even when each block of the input adds less to them than `max_untracked_memory`: such growth is not yet in the memory
-- tracker of the thread, and it used to be noticed only by the other processors of the thread, e.g. reading.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);

-- 4000 series with a sample every 15 seconds for 6 hours, like the samples table of a `TimeSeries` table:
-- the states of `timeSeriesRateToGrid` for a grid of 356 points take much more memory than the 10 MB limit used below.
INSERT INTO t SELECT sipHash64(number % 4000), toDateTime64(15 * intDiv(number, 4000), 3), number FROM numbers(4000 * 1440);

SELECT count(), sum(length(r))
FROM (SELECT id, timeSeriesRateToGrid(toDateTime64(300, 3), toDateTime64(21600, 3), toDecimal64('60', 3), toDecimal64('300', 3))(timestamp, value) AS r FROM t GROUP BY id)
SETTINGS optimize_aggregation_in_order = 0, max_threads = 4, log_comment = '05443_hash';

SELECT count(), sum(length(r))
FROM (SELECT id, timeSeriesRateToGrid(toDateTime64(300, 3), toDateTime64(21600, 3), toDecimal64('60', 3), toDecimal64('300', 3))(timestamp, value) AS r FROM t GROUP BY id)
SETTINGS optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 10000000, max_block_size = 65409, max_threads = 4,
    max_untracked_memory = 4194304, log_comment = '05443_in_order';

SYSTEM FLUSH LOGS query_log;

-- The hash aggregation keeps all the states. The aggregation in order flushes them in blocks of 10 MB, so it takes less
-- memory; before the fix the blocks were not flushed, and it took about twice as much as the hash aggregation.
SELECT anyIf(memory_usage, log_comment = '05443_in_order') < 1.25 * anyIf(memory_usage, log_comment = '05443_hash')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05443_hash', '05443_in_order');

DROP TABLE t;
