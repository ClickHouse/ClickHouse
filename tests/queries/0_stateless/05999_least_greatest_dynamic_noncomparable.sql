WITH
    initializeAggregation('sumState', toUInt64(10))::Variant(AggregateFunction(sum, UInt64), UInt64) AS a,
    initializeAggregation('sumState', number)::Variant(AggregateFunction(sum, UInt64), UInt64) AS b
SELECT least(a, b) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10))::Variant(AggregateFunction(sum, UInt64), UInt64) AS a,
    initializeAggregation('sumState', number)::Variant(AggregateFunction(sum, UInt64), UInt64) AS b
SELECT greatest(b, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Variant(AggregateFunction(sum, UInt64), UInt64) AS a
SELECT least([a], [a]) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Variant(AggregateFunction(sum, UInt64), UInt64) AS a
SELECT greatest(tuple(a), tuple(a)) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10))::Dynamic AS a,
    initializeAggregation('sumState', number)::Dynamic AS b
SELECT least(a, b) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH
    initializeAggregation('sumState', toUInt64(10))::Dynamic AS a,
    initializeAggregation('sumState', number)::Dynamic AS b
SELECT greatest(b, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Dynamic AS a
SELECT least([a], [a]) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Dynamic AS a
SELECT greatest(map('x', a), map('x', a)) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT least(initializeAggregation('sumState', toUInt64(10))::Dynamic); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Dynamic(max_types = 0) AS a
SELECT least(a, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH initializeAggregation('sumState', number)::Dynamic(max_types = 0) AS a
SELECT greatest(a, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Shared values can themselves contain columns with runtime types.
WITH [initializeAggregation('sumState', number)::Dynamic]::Dynamic(max_types = 0) AS a
SELECT least(a, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

WITH tuple(initializeAggregation('sumState', number)::Dynamic(max_types = 0))::Dynamic(max_types = 0) AS a
SELECT greatest(a, a) FROM numbers(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Ordinary comparable values, including shared values and nested columns, still work.
SELECT least(number::Dynamic, toUInt64(1)::Dynamic), greatest(number::Dynamic, toUInt64(1)::Dynamic) FROM numbers(3);
SELECT least(number::Dynamic(max_types = 0), toUInt64(1)::Dynamic(max_types = 0)), greatest(number::Dynamic(max_types = 0), toUInt64(1)::Dynamic(max_types = 0)) FROM numbers(3);
SELECT least(number::Variant(UInt64, String), 1::Variant(UInt64, String)), greatest(number::Variant(UInt64, String), 1::Variant(UInt64, String)) FROM numbers(3);
SELECT least([number::Dynamic], [toUInt64(1)::Dynamic]), greatest([number::Dynamic], [toUInt64(1)::Dynamic]) FROM numbers(3);
SELECT least(NULL::Dynamic, 1::Dynamic), greatest(1::Dynamic, NULL::Dynamic);
WITH [number::Dynamic]::Dynamic(max_types = 0) AS a
SELECT least(a, a), greatest(a, a) FROM numbers(2);
