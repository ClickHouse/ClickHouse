-- Merging two `quantile` states: the reservoir size guard and the replacement pass that a share of
-- exactly three quarters selects (ReservoirSampler::merge, src/AggregateFunctions/ReservoirSampler.h).
--
-- Expected behaviour source: the FunctionDocumentation block of `quantile`
-- (src/AggregateFunctions/AggregateFunctionQuantile.cpp): "This function applies reservoir sampling
-- with a reservoir size up to 8192 and a random number generator for sampling." So a merged state
-- still answers with a value that one of the two merged states was given, and two states whose
-- reservoir sizes differ cannot describe one sample and are not merged at all.

-- A serialized state carries its own reservoir size. A state whose size is not the 8192 that every
-- state built by the server has cannot be merged into such a state. The blob is the serialized form of
-- `quantileState`: reservoir size 3, 5 values seen, the generator, 3 samples of 1.
SELECT quantileMerge(x) FROM (SELECT CAST(unhex('030000000000000005000000000000001C36333634313336323233383436373933303035203020313233343539010000000000000001000000000000000100000000000000'), 'AggregateFunction(quantile, UInt64)') AS x); -- { serverError POCO_EXCEPTION }

-- The same for an odd reservoir size, 8193: the merge is refused before a single slot of the
-- reservoir is read, so no state reachable from SQL ever runs a merge with an odd reservoir size.
SELECT quantileMerge(x) FROM (SELECT CAST(unhex('012000000000000003000000000000001C36333634313336323233383436373933303035203020313233343539010000000000000001000000000000000100000000000000'), 'AggregateFunction(quantile, UInt64)') AS x); -- { serverError POCO_EXCEPTION }

-- 10000 and 30000 values: both states hold a full reservoir of 8192 samples, and the right state owns
-- exactly three quarters of the 40000 values, so every slot of the merged reservoir has to take the
-- sample of the right state with probability 0.75. Whichever slots take it, every sample of both
-- states is 7, so the merged state answers 7.
SELECT finalizeAggregation(
    (SELECT quantileState(7::UInt64) FROM numbers(10000)) + (SELECT quantileState(7::UInt64) FROM numbers(30000)));

-- The same share with a different value on each side: the merge keeps only values it was given.
SELECT finalizeAggregation(
    (SELECT quantileState(1::UInt64) FROM numbers(10000)) + (SELECT quantileState(2::UInt64) FROM numbers(30000))) BETWEEN 1 AND 2;

-- A share of two thirds (20000 of 30000) and a share of one quarter (10000 of 40000) pick the other
-- two replacement passes. The answer does not depend on which pass runs.
SELECT finalizeAggregation(
    (SELECT quantileState(7::UInt64) FROM numbers(10000)) + (SELECT quantileState(7::UInt64) FROM numbers(20000)));
SELECT finalizeAggregation(
    (SELECT quantileState(7::UInt64) FROM numbers(30000)) + (SELECT quantileState(7::UInt64) FROM numbers(10000)));
