-- More than one batch of distinct shared values must remain comparable.
WITH [number::Dynamic]::Dynamic(max_types = 0) AS a
SELECT sum(length(least(a, a))), sum(length(greatest(a, a))) FROM numbers(300);

WITH [number::Dynamic]::Dynamic(max_types = 0) AS a
SELECT sum(least(a, a) = a), sum(greatest(a, a) = a) FROM numbers(255, 3);

-- Switching encoded outer types must not reuse the preceding type.
WITH if(
    number % 2 = 0,
    [number::Dynamic]::Dynamic(max_types = 0),
    tuple(number::Dynamic)::Dynamic(max_types = 0)) AS a
SELECT count(least(a, a)) FROM numbers(300);

WITH if(
    number % 2 = 0,
    [number::Dynamic]::Dynamic(max_types = 0),
    tuple(number::Dynamic)::Dynamic(max_types = 0)) AS a
SELECT sum(least(a, a) = a), sum(greatest(a, a) = a) FROM numbers(255, 3);

-- The last batch must also be validated, including equal arguments.
WITH if(
    number = 299,
    [initializeAggregation('sumState', number)::Dynamic],
    [number::Dynamic])::Dynamic(max_types = 0) AS a
SELECT sum(length(least(a, a))) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH if(
    number = 299,
    [initializeAggregation('sumState', number)::Dynamic],
    [number::Dynamic])::Dynamic(max_types = 0) AS a
SELECT sum(length(greatest(a, a))) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The batch boundary cannot hide a non-comparable value.
WITH if(
    number = 256,
    [initializeAggregation('sumState', number)::Dynamic],
    [number::Dynamic])::Dynamic(max_types = 0) AS a
SELECT sum(length(greatest(a, a))) FROM numbers(300); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
