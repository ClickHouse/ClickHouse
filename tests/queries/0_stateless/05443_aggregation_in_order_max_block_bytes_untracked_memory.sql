-- `aggregation_in_order_max_block_bytes` must see the growth of the states that is still in the untracked memory of the thread.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree ORDER BY (id, timestamp);
INSERT INTO t SELECT sipHash64(number % 4000), toDateTime64(15 * intDiv(number, 4000), 3), number FROM numbers(4000 * 1440);
OPTIMIZE TABLE t FINAL;

-- One thread and one part, so the result blocks are the blocks of `AggregatingInOrderTransform`.
-- The high `max_untracked_memory` keeps the growth of the states out of the memory tracker: without the fix all 4000 groups come in one block.
SELECT count(), sum(l), max(bs) < 1000
FROM
(
    SELECT blockSize() AS bs, length(r) AS l
    FROM
    (
        SELECT id, timeSeriesRateToGrid(toDateTime64(300, 3), toDateTime64(21600, 3), toDecimal64('60', 3), toDecimal64('300', 3))(timestamp, value) AS r
        FROM t
        GROUP BY id
    )
)
SETTINGS optimize_aggregation_in_order = 1, aggregation_in_order_max_block_bytes = 10000000, max_block_size = 65409, max_threads = 1,
    max_untracked_memory = 1000000000, memory_profiler_step = 0;

DROP TABLE t;
