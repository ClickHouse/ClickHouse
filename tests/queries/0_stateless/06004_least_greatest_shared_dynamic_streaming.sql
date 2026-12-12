-- Different numeric types may be encoded inside the same shared array.
WITH [if(number % 2 = 0, number::UInt64::Dynamic, number::UInt16::Dynamic)]::Dynamic(max_types = 0) AS a
SELECT sum(length(least(a, a))), sum(length(greatest(a, a))) FROM numbers(300);

-- A non-numeric element still follows the full validation path.
WITH if(number = 1, ['text'::Dynamic], [number::Dynamic])::Dynamic(max_types = 0) AS a
SELECT sum(length(least(a, a))), sum(length(greatest(a, a))) FROM numbers(3);

-- Validation must not stop at the first batch of comparable numeric values.
WITH if(
    number = 299,
    [initializeAggregation('sumState', number)::Dynamic],
    [number::Dynamic])::Dynamic(max_types = 0) AS a
SELECT sum(length(least(a, a))) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH arrayMap(
    x -> if(x = 31, initializeAggregation('sumState', toUInt64(1))::Dynamic, x::Dynamic),
    range(32))::Dynamic(max_types = 0) AS a
SELECT greatest(a, a); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
