-- Closes: https://github.com/ClickHouse/ClickHouse/issues/139860
-- Related: https://github.com/ClickHouse/ClickHouse/issues/147981
-- `if` and `multiIf` convert branches in different ways, so an `if` chain is rewritten only when no branch needs a conversion.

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

-- `if` keeps the trailing zero bytes of a `FixedString` branch, `multiIf` removes them.
SELECT number, hex(if(number = 0, toFixedString('a', 2), if(number = 1, 'b', 'c')))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1;

-- Every `if` returns `Nullable(Bool)`, but the `UInt8` branch needs a conversion.
SELECT number, toUInt8(if(number = 0, true, if(number = 1, toNullable(true), toUInt8(200))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, compile_expressions = 0;

-- The branches of the flat `multiIf` have no common type.
SELECT number, if(number = 0, toDate('2020-01-01'), if(number = 1, toTime64('12:00:00', 6), toDateTime('2020-01-01 00:00:00', 'UTC')))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, use_variant_as_common_type = 0;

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

-- `if` keeps the trailing zero bytes of a `FixedString` branch, `multiIf` removes them.
SELECT number, hex(if(number = 0, toFixedString('a', 2), if(number = 1, 'b', 'c')))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0;

-- Every `if` returns `Nullable(Bool)`, but the `UInt8` branch needs a conversion.
SELECT number, toUInt8(if(number = 0, true, if(number = 1, toNullable(true), toUInt8(200))))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, compile_expressions = 0;

-- The branches of the flat `multiIf` have no common type.
SELECT number, if(number = 0, toDate('2020-01-01'), if(number = 1, toTime64('12:00:00', 6), toDateTime('2020-01-01 00:00:00', 'UTC')))
FROM numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, use_variant_as_common_type = 0;

-- `Nullable`, `NULL` and `LowCardinality` do not need a conversion.
SELECT countIf(explain LIKE '%function_name: multiIf%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, NULL, if(number = 1, toNullable('a'), if(number = 2, toLowCardinality('b'), 'c'))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1, optimize_if_transform_strings_to_enum = 0;

-- An inner chain is still rewritten when only the outer `if` needs a conversion.
SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, 300, if(number = 1, 1, if(number = 2, 2, 3))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1;

-- Only the innermost `if` needs a conversion: it stays the last argument of the `multiIf`.
SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, [toUInt16(0)], if(number = 1, [toUInt16(1)], if(number = 2, [toUInt16(2)], [toUInt8(3)]))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, materialize('a'), if(number = 1, materialize('b'), if(number = 2, materialize(toFixedString('c', 2)), materialize('d')))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT
    number,
    hex(if(number = 0, materialize('a'), if(number = 1, materialize('b'), if(number = 2, materialize(toFixedString('c', 2)), materialize('d'))))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, true, if(number = 2, toNullable(true), toUInt8(200))))),
    toUInt8(if(number = 0, true, if(number = 1, toNullable(true), if(number = 2, true, toUInt8(200))))),
    toString(if(number = 0, toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'), if(number = 1, toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo'), if(number = 2, toDate('2020-01-03'), toDateTime('2020-01-04 00:00:00', 'Asia/Tokyo'))))),
    toString(if(number = 0, toDateTime('2020-01-01 00:00:00', 'Europe/Berlin'), if(number = 1, toDateTime('2020-01-02 00:00:00', 'Europe/Berlin'), if(number = 2, toDate('2020-01-03'), toDateTime('2020-01-04 00:00:00', 'Asia/Tokyo')))))
FROM numbers(4)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, compile_expressions = 0;

SELECT
    number,
    hex(if(number = 0, materialize('a'), if(number = 1, materialize('b'), if(number = 2, materialize(toFixedString('c', 2)), materialize('d'))))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, true, if(number = 2, toNullable(true), toUInt8(200))))),
    toUInt8(if(number = 0, true, if(number = 1, toNullable(true), if(number = 2, true, toUInt8(200))))),
    toString(if(number = 0, toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'), if(number = 1, toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo'), if(number = 2, toDate('2020-01-03'), toDateTime('2020-01-04 00:00:00', 'Asia/Tokyo'))))),
    toString(if(number = 0, toDateTime('2020-01-01 00:00:00', 'Europe/Berlin'), if(number = 1, toDateTime('2020-01-02 00:00:00', 'Europe/Berlin'), if(number = 2, toDate('2020-01-03'), toDateTime('2020-01-04 00:00:00', 'Asia/Tokyo')))))
FROM numbers(4)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, compile_expressions = 0;

-- A `Bool` branch can hold 200, and the cast to `Nullable(Bool)` in `multiIf` would change it to 1.
SELECT
    number,
    toUInt8(if(number = 0, if(number = 1, true, toUInt8(200)), if(number = 1, toNullable(true), false))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, if(number = 2, true, toUInt8(200)), toNullable(false)))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, toNullable(false), if(number = 2, if(number = 1, true, toUInt8(200)), toNullable(true))))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, toNullable(false), value)))
FROM (SELECT number, if(number = 1, true, toUInt8(200)) AS value FROM numbers(4))
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1, compile_expressions = 0;

SELECT
    number,
    toUInt8(if(number = 0, if(number = 1, true, toUInt8(200)), if(number = 1, toNullable(true), false))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, if(number = 2, true, toUInt8(200)), toNullable(false)))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, toNullable(false), if(number = 2, if(number = 1, true, toUInt8(200)), toNullable(true))))),
    toUInt8(if(number = 0, toNullable(true), if(number = 1, toNullable(false), value)))
FROM (SELECT number, if(number = 1, true, toUInt8(200)) AS value FROM numbers(4))
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0, compile_expressions = 0;

-- The `if` with a `Bool` branch stays the last argument of the `multiIf`, and a chain of only `Nullable(Bool)` is rewritten in full.
SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, toNullable(true), if(number = 1, toNullable(false), if(number = 2, if(number = 1, true, toUInt8(200)), toNullable(true)))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT countIf(explain LIKE '%function_name: multiIf%'), countIf(explain LIKE '%function_name: if,%')
FROM (EXPLAIN QUERY TREE SELECT if(number = 0, toNullable(true), if(number = 1, toNullable(false), toNullable(true))) FROM numbers(4))
SETTINGS optimize_if_chain_to_multiif = 1;
