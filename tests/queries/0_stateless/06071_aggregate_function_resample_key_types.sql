-- The -Resample combinator takes its resampling key from the last argument and splits the rows into
-- the half-open intervals [start, end) of width `step`. Expected behaviour: the documentation of the
-- combinator, registerAggregateFunctionCombinatorResample in
-- src/AggregateFunctions/Combinators/AggregateFunctionResample.cpp -- "the type of the last argument
-- should be native integer or integer-like". Besides a native integer, every type whose value is read
-- as an integer is such a key; each one is resampled by that numeric value. Keys outside [start, end)
-- are dropped.

-- Date: 1970-01-01 .. 1970-01-05 are the day numbers 0 .. 4, so [0,2) sums 0+1 and [2,4) sums 2+3.
SELECT sumResample(0, 4, 2)(number, toDate(number)) FROM numbers(5);
-- DateTime: the key is the epoch second, so it does not depend on the session time zone.
SELECT sumResample(0, 4, 2)(number, toDateTime(number)) FROM numbers(5);
-- DateTime64 is accepted as a key type by the same condition, but reading such a key then fails with
-- NOT_IMPLEMENTED for every row, so there is no DateTime64 result that this test could assert:
-- https://github.com/ClickHouse/ClickHouse/issues/137818
-- Enum8: the key is the number behind the name.
SELECT sumResample(0, 4, 2)(number, CAST(number AS Enum8('a' = 0, 'b' = 1, 'c' = 2, 'd' = 3, 'e' = 4))) FROM numbers(5);
-- Interval: the key is the number of units.
SELECT sumResample(0, 4, 2)(number, toIntervalDay(number)) FROM numbers(5);
-- A type that is not read as an integer is rejected where the function is created. String is one.
SELECT sumResample(0, 4, 2)(number, toString(number)) FROM numbers(5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- For a signed key both bounds are read as Int64 whatever the sign of the parameter itself is.
-- An unsigned `start` with a signed `end`: the intervals are [1,3) and [3,5), and the key 4 is dropped.
SELECT sumResample(1, toInt64(4), 2)(number, toInt8(number)) FROM numbers(5);
-- The other way round, with a signed `start`: the interval [-2,0) stays below every key.
SELECT sumResample(-2, 4, 2)(number, toInt8(number)) FROM numbers(5);
