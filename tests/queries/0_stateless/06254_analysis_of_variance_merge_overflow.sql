-- `analysisOfVariance` must throw when a group count or the total number of rows does not fit into UInt64, instead of wrapping it.

-- Group 0 has 3 rows, group 1 has 2. Totals that still fit do not change the result:
-- 5 * 2^61 by multiplying equals the sum of two states multiplied by 2^60, and a total of exactly 2^64 - 1 is accepted.
SELECT finalizeAggregation(multiply(s, toUInt64(2305843009213693952))) = finalizeAggregation(multiply(s, toUInt64(1152921504606846976)) + multiply(s, toUInt64(1152921504606846976))), tupleElement(finalizeAggregation(multiply(s, toUInt64(2305843009213693952))), 1) > 0 FROM (SELECT analysisOfVarianceState(v, g) AS s FROM values('v Float64, g UInt8', (1, 0), (2, 0), (4, 0), (3, 1), (5, 1)));
SELECT isFinite(tupleElement(finalizeAggregation(multiply(s, toUInt64(3689348814741910323))), 1)) FROM (SELECT analysisOfVarianceState(v, g) AS s FROM values('v Float64, g UInt8', (1, 0), (2, 0), (4, 0), (3, 1), (5, 1)));

-- Totals past 2^64.
-- Every group fits (3 * 2^62 and 2^63), the total does not.
SELECT finalizeAggregation(multiply(s, toUInt64(4611686018427387904))) FROM (SELECT analysisOfVarianceState(v, g) AS s FROM values('v Float64, g UInt8', (1, 0), (2, 0), (4, 0), (3, 1), (5, 1))); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- The count of group 0 does not fit: 3 * (2^63 + 1).
SELECT finalizeAggregation(multiply(s, toUInt64(9223372036854775809))) FROM (SELECT analysisOfVarianceState(v, g) AS s FROM values('v Float64, g UInt8', (1, 0), (2, 0), (4, 0), (3, 1), (5, 1))); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- -Merge of two states with 5 * 2^61 rows each.
SELECT analysisOfVarianceMerge(m) FROM (SELECT multiply(s, toUInt64(2305843009213693952)) AS m FROM (SELECT analysisOfVarianceState(v, g) AS s FROM values('v Float64, g UInt8', (1, 0), (2, 0), (4, 0), (3, 1), (5, 1))), numbers(2)); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- A deserialized state whose group counts (2^63 + 1, 2^63 + 2) fit but whose total does not.
SELECT finalizeAggregation(CAST(unhex('02000000000000F03F000000000000004002000000000000F03F00000000000010400201000000000000800200000000000080'), 'AggregateFunction(analysisOfVariance, Float64, UInt8)')); -- { serverError ARGUMENT_OUT_OF_BOUND }
