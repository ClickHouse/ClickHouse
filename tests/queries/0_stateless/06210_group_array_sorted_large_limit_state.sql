-- groupArraySorted(N) with N > 1000000 keeps up to 2 * N - 1 values in its state, and the state must be readable.

-- The state holds N + 1 values: a 3-byte size and 8 bytes per value.
SELECT any(length(CAST(s, 'String'))) = 3 + 8 * 1000002, groupArraySortedMerge(1000001)(CAST(CAST(s, 'String'), 'AggregateFunction(groupArraySorted(1000001), UInt64)')) = range(toUInt64(1000001))
FROM (SELECT groupArraySortedState(1000001)(number) AS s FROM numbers(1000002));

-- The largest state: 2 * N - 1 values, one less than the size that triggers the trim.
SELECT any(length(CAST(s, 'String'))) = 3 + 8 * 2000001, groupArraySortedMerge(1000001)(CAST(CAST(s, 'String'), 'AggregateFunction(groupArraySorted(1000001), UInt64)')) = range(toUInt64(1000001))
FROM (SELECT groupArraySortedState(1000001)(number) AS s FROM numbers(2000001));

-- A size of 2 * N cannot come from a valid state and is rejected before any value is read.
SELECT CAST(unhex('82897A'), 'AggregateFunction(groupArraySorted(1000001), UInt64)'); -- { serverError TOO_LARGE_ARRAY_SIZE }

SELECT groupArraySortedMerge(1000001)(CAST(CAST(s, 'String'), 'AggregateFunction(groupArraySorted(1000001), String)')) = arraySlice(arraySort(arrayMap(x -> toString(x), range(1000002))), 1, 1000001)
FROM (SELECT groupArraySortedState(1000001)(toString(number)) AS s FROM numbers(1000002));

DROP TABLE IF EXISTS t_group_array_sorted_large;
CREATE TABLE t_group_array_sorted_large (k UInt8, s AggregateFunction(groupArraySorted(1000001), UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO t_group_array_sorted_large SELECT 0, groupArraySortedState(1000001)(number) FROM numbers(1000002);
INSERT INTO t_group_array_sorted_large SELECT 0, groupArraySortedState(1000001)(number + 1000002) FROM numbers(1000002);
SELECT groupArraySortedMerge(1000001)(s) = range(toUInt64(1000001)) FROM t_group_array_sorted_large;
OPTIMIZE TABLE t_group_array_sorted_large FINAL;
SELECT count() FROM t_group_array_sorted_large;
SELECT finalizeAggregation(s) = range(toUInt64(1000001)) FROM t_group_array_sorted_large;
DROP TABLE t_group_array_sorted_large;
