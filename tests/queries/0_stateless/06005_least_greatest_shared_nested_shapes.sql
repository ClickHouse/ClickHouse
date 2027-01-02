WITH arrayMap(x -> toString(number + x)::Dynamic, range(32))::Dynamic(max_types = 0) AS a
SELECT sum(least(a, a) = a), sum(greatest(a, a) = a) FROM numbers(300);

WITH arrayMap(
    x -> if(x = 31, initializeAggregation('sumState', toUInt64(1))::Dynamic, toString(x)::Dynamic),
    range(32))::Dynamic(max_types = 0) AS a
SELECT least(a, a); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH tuple(arrayMap(x -> (number + x)::Dynamic, range(32)))::Dynamic(max_types = 0) AS a
SELECT sum(least(a, a) = a), sum(greatest(a, a) = a) FROM numbers(300);

-- The last element of a nested tuple array must still be checked.
WITH tuple(arrayMap(
    x -> if(number = 299 AND x = 31, initializeAggregation('sumState', number)::Dynamic, (number + x)::Dynamic),
    range(32)))::Dynamic(max_types = 0) AS a
SELECT sum(least(a, a) = a) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH tuple(arrayMap(
    x -> if(number = 299 AND x = 31, initializeAggregation('sumState', number)::Dynamic, (number + x)::Dynamic),
    range(32)))::Dynamic(max_types = 0) AS a
SELECT sum(greatest(a, a) = a) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
