-- Related: https://github.com/ClickHouse/ClickHouse/issues/147981
-- An inner `if` converts its branches to its own type first, so it is flattened only when its type is the result type.

SET enable_analyzer = 1;

-- `Bool` and `UInt8` are equal types with different values.
SELECT number, toUInt8(if(number = 0, true, if(number = 1, toUInt8(200), toNullable(toUInt8(7)))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1;

-- The inner `if` converts `Int64` to `Decimal`, the outer one converts it to `Float64`.
SELECT number, if(number = 0, toFloat64(0.5), if(number = 1, toInt64(9007199254740993), toDecimal32(1.25, 4)))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, allow_lossy_numeric_supertype = 1;

SELECT number, dynamicType(value), dynamicElement(value, 'UInt16')
FROM (SELECT number, if(number = 0, 'x'::Dynamic, if(number = 1, toUInt8(1), toUInt16(2))) AS value FROM numbers(3))
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT number, variantType(if(number = 0, 'x'::Variant(Int64, String, UInt8), if(number = 1, toUInt8(1), toInt64(-1))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, use_variant_as_common_type = 1, allow_suspicious_variant_types = 1;

-- `Bool` and `UInt8` are equal types with different values.
SELECT number, toUInt8(if(number = 0, true, if(number = 1, toUInt8(200), toNullable(toUInt8(7)))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0;

-- The inner `if` converts `Int64` to `Decimal`, the outer one converts it to `Float64`.
SELECT number, if(number = 0, toFloat64(0.5), if(number = 1, toInt64(9007199254740993), toDecimal32(1.25, 4)))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, allow_lossy_numeric_supertype = 1;

SELECT number, dynamicType(value), dynamicElement(value, 'UInt16')
FROM (SELECT number, if(number = 0, 'x'::Dynamic, if(number = 1, toUInt8(1), toUInt16(2))) AS value FROM numbers(3))
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0;

SELECT number, variantType(if(number = 0, 'x'::Variant(Int64, String, UInt8), if(number = 1, toUInt8(1), toInt64(-1))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, use_variant_as_common_type = 1, allow_suspicious_variant_types = 1;

-- Only the inner `if` with the result type is flattened.
SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, 300, if(number = 1, 1, if(number = 2, 400, if(number = 3, 2, 3)))) FROM numbers(5))
SETTINGS optimize_if_chain_to_multiif = 1;
