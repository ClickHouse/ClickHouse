WITH
    initializeAggregation('sumState', toUInt64(10)) AS a,
    initializeAggregation('sumState', number) AS b
SELECT finalizeAggregation(least(a, b))
FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10)) AS a,
    initializeAggregation('sumState', number) AS b
SELECT finalizeAggregation(greatest(b, a))
FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT least(initializeAggregation('sumState', number))
FROM numbers(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10)) AS a,
    initializeAggregation('sumState', number) AS b
SELECT least(tuple(a), tuple(b))
FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10)) AS a,
    initializeAggregation('sumState', number) AS b
SELECT greatest([a], [b])
FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT least(3, 2, 1), greatest('a', 'z');
