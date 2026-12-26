-- MIN, MAX AND FAMILY should check for errors in its input
SELECT finalizeAggregation(CAST(unhex('0F00000030'), 'AggregateFunction(min, String)')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('FFFF000030'), 'AggregateFunction(min, String)')); -- { serverError CANNOT_READ_ALL_DATA }

-- UBSAN
SELECT 'ubsan', hex(finalizeAggregation(CAST(unhex('4000000030313233343536373839303132333435363738393031323334353637383930313233343536373839303132333435363738393031323334353637383930313233010000000000000000'),
                                             'AggregateFunction(argMax, String, UInt64)')));

-- aggThrow should check for errors in its input
SELECT finalizeAggregation(CAST('', 'AggregateFunction(aggThrow(0.), UInt8)')); -- { serverError ATTEMPT_TO_READ_AFTER_EOF }

-- categoricalInformationValue should check for errors in its input
SELECT finalizeAggregation(CAST(unhex('01000000000000000100000000000000'),
                                'AggregateFunction(categoricalInformationValue, UInt8, UInt8)')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('0101000000000000000100000000000000020000000000000001000000000000'),
    'AggregateFunction(categoricalInformationValue, Nullable(UInt8), UInt8)')); -- { serverError CANNOT_READ_ALL_DATA }

-- groupArray should check for errors in its input
SELECT finalizeAggregation(CAST(unhex('5FF3001310132'), 'AggregateFunction(groupArray, String)'));  -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('FF000000000000000001000000000000000200000000000000'), 'AggregateFunction(groupArray, UInt64)')); -- { serverError CANNOT_READ_ALL_DATA }

-- Same for groupArrayMovingXXXX
SELECT finalizeAggregation(CAST(unhex('0FF00000000000000001000000000000000300000000000000'), 'AggregateFunction(groupArrayMovingSum, UInt64)')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('0FF00000000000000001000000000000000300000000000000'), 'AggregateFunction(groupArrayMovingAvg, UInt64)')); -- { serverError CANNOT_READ_ALL_DATA }

-- Histogram
SELECT finalizeAggregation(CAST(unhex('00000000000024C000000000000018C00500000000000024C0000000000000F03F00000000000022C0000000000000F03F00000000000020C0000000000000'),
    'AggregateFunction(histogram(5), Int64)')); -- { serverError CANNOT_READ_ALL_DATA }

-- StatisticalSample
SELECT finalizeAggregation(CAST(unhex('0F01000000000000244000000000000026400000000000002840000000000000244000000000000026400000000000002840000000000000F03F'),
                                'AggregateFunction(mannWhitneyUTest, Float64, UInt8)')); -- { serverError CANNOT_READ_ALL_DATA }
-- `add` never stores NaN in these samples, and a NaN made the ranks loop forever, ignoring `max_execution_time`.
SELECT mannWhitneyUTestMerge(s) FROM (SELECT CAST(unhex('0101000000000000F87F000000000000F03F'), 'AggregateFunction(mannWhitneyUTest, Float64, UInt8)') AS s); -- { serverError INCORRECT_DATA }
SELECT rankCorrMerge(s) FROM (SELECT CAST(unhex('0101000000000000F87F000000000000F03F'), 'AggregateFunction(rankCorr, Float64, Float64)') AS s); -- { serverError INCORRECT_DATA }
SELECT kolmogorovSmirnovTestMerge(s) FROM (SELECT CAST(unhex('0202000000000000F03F0000000000000040000000000000F87F0000000000000840'), 'AggregateFunction(kolmogorovSmirnovTest, Float64, UInt8)') AS s); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex('0202000000000000F87F000000000000F03F000000000000F87F0000000000000040'), 'AggregateFunction(largestTriangleThreeBuckets(3), Float64, Float64)')); -- { serverError INCORRECT_DATA }
-- Infinities are valid samples.
SELECT mannWhitneyUTestMerge(s) = (SELECT mannWhitneyUTest(v, g) FROM values('v Float64, g UInt8', (inf, 0), (1, 0), (2, 0), (3, 1), (4, 1)))
FROM (SELECT CAST(unhex('0302000000000000F07F000000000000F03F000000000000004000000000000008400000000000001040'), 'AggregateFunction(mannWhitneyUTest, Float64, UInt8)') AS s);

-- maxIntersections
SELECT finalizeAggregation(CAST(unhex('0F010000000000000001000000000000000300000000000000FFFFFFFFFFFFFFFF03340B9B047F000001000000000000000500000065000000FFFFFFFFFFFFFFFF'),
                                'AggregateFunction(maxIntersections, UInt8, UInt8)')); -- { serverError CANNOT_READ_ALL_DATA }

-- sequenceNextNode (This was fine because it would fail in the next readBinary call, but better to add a test)
SELECT finalizeAggregation(CAST(unhex('FFFFFFF014181056F38010000000000000001FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'),
                                'AggregateFunction(sequenceNextNode(''forward'', ''head''), DateTime, Nullable(String), UInt8, Nullable(UInt8))'))
    SETTINGS enable_funnel_functions=1; -- { serverError CANNOT_READ_ALL_DATA }

-- Fuzzer (ALL)
SELECT finalizeAggregation(CAST(unhex('FFFFFFF014181056F38010000000000000001FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF014181056F38010000000000000001FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'),
                                'AggregateFunction(sequenceNextNode(\'forward\', \'head\'), DateTime, Nullable(String), UInt8, Nullable(UInt8))'))
    SETTINGS enable_funnel_functions = 1, max_memory_usage = 100000000; -- { serverError CANNOT_READ_ALL_DATA }

-- Fuzzer 2 (UBSAN)
SELECT finalizeAggregation(CAST(unhex('FFFFFFF014181056F38010000000000000001FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'),
                                'AggregateFunction(sequenceNextNode(\'forward\', \'head\'), DateTime, Nullable(String), UInt8, Nullable(UInt8))'))
    SETTINGS enable_funnel_functions = 1; -- { serverError CANNOT_READ_ALL_DATA }

-- uniqUpTo
SELECT finalizeAggregation(CAST(unhex('04128345AA2BC97190'),
                                'AggregateFunction(uniqUpTo(10), String)')); -- { serverError CANNOT_READ_ALL_DATA }

-- quantiles
SELECT finalizeAggregation(CAST(unhex('0F0000000000000000'),
                                'AggregateFunction(quantileExact, UInt64)')); -- { serverError CANNOT_READ_ALL_DATA }
SELECT finalizeAggregation(CAST(unhex('0F000000000000803F'),
                                'AggregateFunction(quantileTDigest, UInt64)')); -- { serverError CANNOT_READ_ALL_DATA }

-- groupUniqArray over a composite type deserializes each stored key through the ColumnString arena path;
-- a zero string_size must be rejected instead of underflowing to a huge/OOB allocation.
SELECT finalizeAggregation(CAST(unhex('01080000000000000000'),
                                'AggregateFunction(groupUniqArray, Tuple(String))')); -- { serverError INCORRECT_DATA }

-- LowCardinality(String) interns through ColumnUnique. Its arena record has a trailing byte, so an
-- encoded size of zero must be rejected instead of becoming SIZE_MAX at the hash input.
SELECT finalizeAggregation(CAST(unhex('0109000000000000000000'),
    'AggregateFunction(groupUniqArray, Tuple(Variant(LowCardinality(String))))')); -- { serverError INCORRECT_DATA }

-- uniq stores skip_degree as the first byte and thins hashes by 2 ^ skip_degree. Thinning cannot
-- raise the degree beyond one past its budget, so a larger one is rejected. The last accepted
-- degree still admits a count that saturates the hash space, which size() reports as its maximum.
SELECT finalizeAggregation(CAST(unhex('2003FF6321D0F2F6B3C3E0A35D4C'),
                                'AggregateFunction(uniq, UInt64)')); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex('8003FF6321D0F2F6B3C3E0A35D4C'),
                                'AggregateFunction(uniq, UInt64, UInt64)')); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex('1103000002000000040000000600'),
                                'AggregateFunction(uniq, UInt64)')); -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(CAST(unhex('1003000001000000020000000300'),
                                'AggregateFunction(uniq, UInt64)'));
SELECT finalizeAggregation(CAST(unhex(concat('10808004', arrayStringConcat(arrayMap(
                                    i -> hex(reinterpretAsFixedString(toUInt32(i * 65536))),
                                    range(65536))))),
                                'AggregateFunction(uniq, UInt64)'));
-- One past that cap belongs to the cap: until #121303 this raised a bare `Poco::Exception`.
SELECT finalizeAggregation(CAST(unhex('10818004'),
                                'AggregateFunction(uniq, UInt64)')); -- { serverError TOO_LARGE_ARRAY_SIZE }
