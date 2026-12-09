-- The -Distinct combinator applied to an aggregate function with exactly one argument is the only
-- caller of the createWithNumericType overload in src/AggregateFunctions/Helpers.h that takes a
-- Data<> template (src/AggregateFunctions/Combinators/AggregateFunctionDistinct.cpp). That helper
-- picks the specialized single-numeric-value set for every type of FOR_NUMERIC_TYPES
-- (src/DataTypes/IDataType.h), maps Enum8 to the Int8 and Enum16 to the Int16 set, and returns
-- nullptr for any other argument type, where the combinator falls back to its generic set.
-- This test walks all of those argument types and checks that each one deduplicates correctly.
-- Expected behaviour: docs/reference/functions/aggregate-functions/combinators.mdx, "-Distinct":
-- "Every unique combination of arguments will be aggregated only once. Repeating values are
-- ignored. Examples: sum(DISTINCT x) (or sumDistinct(x)), groupArray(DISTINCT x) ...".

-- Every numeric argument type. Seven rows carry the three distinct values 0, 1 and 2, so
-- sumDistinct must add 0 + 1 + 2 = 3 while the plain sum of the same column adds all seven = 6.
SELECT 'UInt8', sumDistinct(x), sum(x) FROM (SELECT toUInt8(number % 3) AS x FROM numbers(7));
SELECT 'UInt16', sumDistinct(x), sum(x) FROM (SELECT toUInt16(number % 3) AS x FROM numbers(7));
SELECT 'UInt32', sumDistinct(x), sum(x) FROM (SELECT toUInt32(number % 3) AS x FROM numbers(7));
SELECT 'UInt64', sumDistinct(x), sum(x) FROM (SELECT toUInt64(number % 3) AS x FROM numbers(7));
SELECT 'UInt128', sumDistinct(x), sum(x) FROM (SELECT toUInt128(number % 3) AS x FROM numbers(7));
SELECT 'UInt256', sumDistinct(x), sum(x) FROM (SELECT toUInt256(number % 3) AS x FROM numbers(7));
SELECT 'Int8', sumDistinct(x), sum(x) FROM (SELECT toInt8(number % 3) AS x FROM numbers(7));
SELECT 'Int16', sumDistinct(x), sum(x) FROM (SELECT toInt16(number % 3) AS x FROM numbers(7));
SELECT 'Int32', sumDistinct(x), sum(x) FROM (SELECT toInt32(number % 3) AS x FROM numbers(7));
SELECT 'Int64', sumDistinct(x), sum(x) FROM (SELECT toInt64(number % 3) AS x FROM numbers(7));
SELECT 'Int128', sumDistinct(x), sum(x) FROM (SELECT toInt128(number % 3) AS x FROM numbers(7));
SELECT 'Int256', sumDistinct(x), sum(x) FROM (SELECT toInt256(number % 3) AS x FROM numbers(7));
SELECT 'BFloat16', sumDistinct(x), sum(x) FROM (SELECT toBFloat16(number % 3) AS x FROM numbers(7));
SELECT 'Float32', sumDistinct(x), sum(x) FROM (SELECT toFloat32(number % 3) AS x FROM numbers(7));
SELECT 'Float64', sumDistinct(x), sum(x) FROM (SELECT toFloat64(number % 3) AS x FROM numbers(7));

-- Enum8 and Enum16 use the Int8 and the Int16 set, keep the enum result type and therefore decode
-- back to the names. Six rows carry two distinct values, so the deduplicated sorted array holds 2.
SELECT 'Enum8', minDistinct(e), maxDistinct(e), groupArraySortedDistinct(4)(e), count(e)
FROM (SELECT CAST(number % 2 AS Enum8('a' = 0, 'b' = 1)) AS e FROM numbers(6));
SELECT 'Enum16', minDistinct(e), maxDistinct(e), groupArraySortedDistinct(4)(e), count(e)
FROM (SELECT CAST((number % 2) * 300 AS Enum16('a' = 0, 'b' = 300)) AS e FROM numbers(6));

-- Argument types the helper does not claim: it must return nullptr and let the combinator use its
-- generic set, which deduplicates the same six rows down to the same two distinct values.
SELECT 'String', groupArraySortedDistinct(4)(x), count(x)
FROM (SELECT toString(number % 2) AS x FROM numbers(6));
SELECT 'Decimal32', groupArraySortedDistinct(4)(x), count(x)
FROM (SELECT toDecimal32(number % 2, 2) AS x FROM numbers(6));
