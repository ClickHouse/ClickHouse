-- A complete aggregate state with more elements than `deserialize` used to accept must be read back whole:
-- `serialize` never had those limits, so merges write such states. In each crafted state below, the last
-- element is past the old limit and must reach the result; repeated set members only make the states small.

-- 16777215 segments [0, 1], then [2, 3].
SELECT finalizeAggregation(CAST(unhex('010000000100000000') || repeat(repeat(unhex('0001'), 4096), 4095) || repeat(unhex('0001'), 4095) || unhex('0203'), 'AggregateFunction(intervalLengthSum, UInt8, UInt8)'));

-- 16777215 empty strings, then 'x'.
SELECT finalizeAggregation(CAST(unhex('80808008') || repeat(repeat(unhex('00'), 4096), 4095) || repeat(unhex('00'), 4095) || unhex('0178'), 'AggregateFunction(distinctDynamicTypes, Dynamic)'));
SELECT finalizeAggregation(CAST(unhex('80808008') || repeat(repeat(unhex('00'), 4096), 4095) || repeat(unhex('00'), 4095) || unhex('0178'), 'AggregateFunction(distinctJSONPaths, JSON)'));

-- One path with 16777215 empty types, then 'x'.
SELECT finalizeAggregation(CAST(unhex('010080808008') || repeat(repeat(unhex('00'), 4096), 4095) || repeat(unhex('00'), 4095) || unhex('0178'), 'AggregateFunction(distinctJSONPathsAndTypes, JSON)'));

-- One event whose string is 16777216 bytes, read back from a part.
SET enable_funnel_functions = 1;
DROP TABLE IF EXISTS t_aggregate_state_over_removed_read_limit;
CREATE TABLE t_aggregate_state_over_removed_read_limit
(
    s AggregateFunction(sequenceNextNode('forward', 'head'), DateTime, String, UInt8, UInt8)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_aggregate_state_over_removed_read_limit
SELECT sequenceNextNodeState('forward', 'head')(toDateTime(number), if(number = 1, repeat(repeat('a', 4096), 4096), 'b'), number = 0, number = 0)
FROM numbers(2);

SELECT length(sequenceNextNodeMerge('forward', 'head')(s)) FROM t_aggregate_state_over_removed_read_limit;

DROP TABLE t_aggregate_state_over_removed_read_limit;
