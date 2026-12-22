-- The functions with weights compare the elements with code that depends on the type of the elements, and sum the
-- weights with code that depends on the type of the weights. Check every type of the elements and of the weights.
-- The arrays have from 0 to 6 and from 0 to 4 elements, so either of the two is the longer one in some rows.

SELECT '--- arrayLevenshteinDistanceWeighted: the result does not depend on the type of the weights ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'UInt8', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'String', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Nullable', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

SELECT '--- arrayLevenshteinDistanceWeighted: the result does not depend on the type of the elements ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Float64', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt16), b::Array(UInt16), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt32), b::Array(UInt32), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt64), b::Array(UInt64), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt128), b::Array(UInt128), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt256), b::Array(UInt256), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int8), b::Array(Int8), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int16), b::Array(Int16), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int32), b::Array(Int32), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int64), b::Array(Int64), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int128), b::Array(Int128), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int256), b::Array(Int256), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float32), b::Array(Float32), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float64), b::Array(Float64), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS DateTime64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Date,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS String,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS FixedString,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Nullable,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS LowCardinality,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Tuple,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Array
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'UInt8', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt16), b::Array(UInt16), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt32), b::Array(UInt32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt64), b::Array(UInt64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt128), b::Array(UInt128), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt256), b::Array(UInt256), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int8), b::Array(Int8), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int16), b::Array(Int16), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int32), b::Array(Int32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int64), b::Array(Int64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int128), b::Array(Int128), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int256), b::Array(Int256), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float32), b::Array(Float32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float64), b::Array(Float64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Float64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS DateTime64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Date,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS String,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS FixedString,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Nullable,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS LowCardinality,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Tuple,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Array
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Int256', round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt16), b::Array(UInt16), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt32), b::Array(UInt32), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt64), b::Array(UInt64), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt128), b::Array(UInt128), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(UInt256), b::Array(UInt256), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int8), b::Array(Int8), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int8,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int16), b::Array(Int16), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int16,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int32), b::Array(Int32), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int64), b::Array(Int64), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int128), b::Array(Int128), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Int256), b::Array(Int256), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float32), b::Array(Float32), wa::Array(Int256), wb::Array(Int256)) != expected) AS Float32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Float64), b::Array(Float64), wa::Array(Int256), wb::Array(Int256)) != expected) AS Float64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal32,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal64,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal128,
    countIf(arrayLevenshteinDistanceWeighted(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal256,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS DateTime64,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Date,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS String,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS FixedString,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Nullable,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS LowCardinality,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Tuple,
    countIf(arrayLevenshteinDistanceWeighted(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Array
FROM numbers(35);

SELECT '--- arraySimilarity: the result does not depend on the type of the weights ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'UInt8', round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arraySimilarity(a, b, wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arraySimilarity(a, b, wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arraySimilarity(a, b, wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arraySimilarity(a, b, wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arraySimilarity(a, b, wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arraySimilarity(a, b, wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arraySimilarity(a, b, wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arraySimilarity(a, b, wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arraySimilarity(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arraySimilarity(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arraySimilarity(a, b, wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arraySimilarity(a, b, wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'String', round(sum(expected), 3),
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Nullable', round(sum(expected), 3),
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt16), wb::Array(UInt16)) != expected) AS UInt16,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt32), wb::Array(UInt32)) != expected) AS UInt32,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int8), wb::Array(Int8)) != expected) AS Int8,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int16), wb::Array(Int16)) != expected) AS Int16,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int32), wb::Array(Int32)) != expected) AS Int32,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(BFloat16), wb::Array(BFloat16)) != expected) AS BFloat16,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float32), wb::Array(Float32)) != expected) AS Float32,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64
FROM numbers(35);

SELECT '--- arraySimilarity: the result does not depend on the type of the elements ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Float64', round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt8,
    countIf(arraySimilarity(a::Array(UInt16), b::Array(UInt16), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt16,
    countIf(arraySimilarity(a::Array(UInt32), b::Array(UInt32), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt32,
    countIf(arraySimilarity(a::Array(UInt64), b::Array(UInt64), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt64,
    countIf(arraySimilarity(a::Array(UInt128), b::Array(UInt128), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt128,
    countIf(arraySimilarity(a::Array(UInt256), b::Array(UInt256), wa::Array(Float64), wb::Array(Float64)) != expected) AS UInt256,
    countIf(arraySimilarity(a::Array(Int8), b::Array(Int8), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int8,
    countIf(arraySimilarity(a::Array(Int16), b::Array(Int16), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int16,
    countIf(arraySimilarity(a::Array(Int32), b::Array(Int32), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int32,
    countIf(arraySimilarity(a::Array(Int64), b::Array(Int64), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int64,
    countIf(arraySimilarity(a::Array(Int128), b::Array(Int128), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int128,
    countIf(arraySimilarity(a::Array(Int256), b::Array(Int256), wa::Array(Float64), wb::Array(Float64)) != expected) AS Int256,
    countIf(arraySimilarity(a::Array(Float32), b::Array(Float32), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float32,
    countIf(arraySimilarity(a::Array(Float64), b::Array(Float64), wa::Array(Float64), wb::Array(Float64)) != expected) AS Float64,
    countIf(arraySimilarity(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal32,
    countIf(arraySimilarity(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal64,
    countIf(arraySimilarity(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal128,
    countIf(arraySimilarity(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(Float64), wb::Array(Float64)) != expected) AS Decimal256,
    countIf(arraySimilarity(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS DateTime64,
    countIf(arraySimilarity(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Date,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS String,
    countIf(arraySimilarity(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS FixedString,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Nullable,
    countIf(arraySimilarity(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS LowCardinality,
    countIf(arraySimilarity(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Tuple,
    countIf(arraySimilarity(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(Float64), wb::Array(Float64)) != expected) AS Array
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'UInt8', round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt8,
    countIf(arraySimilarity(a::Array(UInt16), b::Array(UInt16), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt16,
    countIf(arraySimilarity(a::Array(UInt32), b::Array(UInt32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt32,
    countIf(arraySimilarity(a::Array(UInt64), b::Array(UInt64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt64,
    countIf(arraySimilarity(a::Array(UInt128), b::Array(UInt128), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt128,
    countIf(arraySimilarity(a::Array(UInt256), b::Array(UInt256), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS UInt256,
    countIf(arraySimilarity(a::Array(Int8), b::Array(Int8), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int8,
    countIf(arraySimilarity(a::Array(Int16), b::Array(Int16), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int16,
    countIf(arraySimilarity(a::Array(Int32), b::Array(Int32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int32,
    countIf(arraySimilarity(a::Array(Int64), b::Array(Int64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int64,
    countIf(arraySimilarity(a::Array(Int128), b::Array(Int128), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int128,
    countIf(arraySimilarity(a::Array(Int256), b::Array(Int256), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Int256,
    countIf(arraySimilarity(a::Array(Float32), b::Array(Float32), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Float32,
    countIf(arraySimilarity(a::Array(Float64), b::Array(Float64), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Float64,
    countIf(arraySimilarity(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal32,
    countIf(arraySimilarity(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal64,
    countIf(arraySimilarity(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal128,
    countIf(arraySimilarity(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Decimal256,
    countIf(arraySimilarity(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS DateTime64,
    countIf(arraySimilarity(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Date,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS String,
    countIf(arraySimilarity(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS FixedString,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Nullable,
    countIf(arraySimilarity(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS LowCardinality,
    countIf(arraySimilarity(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Tuple,
    countIf(arraySimilarity(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(UInt8), wb::Array(UInt8)) != expected) AS Array
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Float64), wb::Array(Float64)) AS expected
SELECT
    'Int256', round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt8,
    countIf(arraySimilarity(a::Array(UInt16), b::Array(UInt16), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt16,
    countIf(arraySimilarity(a::Array(UInt32), b::Array(UInt32), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt32,
    countIf(arraySimilarity(a::Array(UInt64), b::Array(UInt64), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt64,
    countIf(arraySimilarity(a::Array(UInt128), b::Array(UInt128), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt128,
    countIf(arraySimilarity(a::Array(UInt256), b::Array(UInt256), wa::Array(Int256), wb::Array(Int256)) != expected) AS UInt256,
    countIf(arraySimilarity(a::Array(Int8), b::Array(Int8), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int8,
    countIf(arraySimilarity(a::Array(Int16), b::Array(Int16), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int16,
    countIf(arraySimilarity(a::Array(Int32), b::Array(Int32), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int32,
    countIf(arraySimilarity(a::Array(Int64), b::Array(Int64), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int64,
    countIf(arraySimilarity(a::Array(Int128), b::Array(Int128), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int128,
    countIf(arraySimilarity(a::Array(Int256), b::Array(Int256), wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256,
    countIf(arraySimilarity(a::Array(Float32), b::Array(Float32), wa::Array(Int256), wb::Array(Int256)) != expected) AS Float32,
    countIf(arraySimilarity(a::Array(Float64), b::Array(Float64), wa::Array(Int256), wb::Array(Int256)) != expected) AS Float64,
    countIf(arraySimilarity(a::Array(Decimal32(2)), b::Array(Decimal32(2)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal32,
    countIf(arraySimilarity(a::Array(Decimal64(3)), b::Array(Decimal64(3)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal64,
    countIf(arraySimilarity(a::Array(Decimal128(4)), b::Array(Decimal128(4)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal128,
    countIf(arraySimilarity(a::Array(Decimal256(5)), b::Array(Decimal256(5)), wa::Array(Int256), wb::Array(Int256)) != expected) AS Decimal256,
    countIf(arraySimilarity(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS DateTime64,
    countIf(arraySimilarity(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Date,
    countIf(arraySimilarity(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS String,
    countIf(arraySimilarity(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS FixedString,
    countIf(arraySimilarity(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Nullable,
    countIf(arraySimilarity(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS LowCardinality,
    countIf(arraySimilarity(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Tuple,
    countIf(arraySimilarity(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b), wa::Array(Int256), wb::Array(Int256)) != expected) AS Array
FROM numbers(35);

SELECT '--- arrayLevenshteinDistance: the result does not depend on the type of the elements ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (x * 3 + number) % 5, range(number % 7)) AS wa,
    arrayMap(x -> (x * 2 + number) % 4, range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistance(a, b) AS expected
SELECT
    sum(expected),
    countIf(arrayLevenshteinDistance(a, b) != expected) AS UInt8,
    countIf(arrayLevenshteinDistance(a::Array(UInt16), b::Array(UInt16)) != expected) AS UInt16,
    countIf(arrayLevenshteinDistance(a::Array(UInt32), b::Array(UInt32)) != expected) AS UInt32,
    countIf(arrayLevenshteinDistance(a::Array(UInt64), b::Array(UInt64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistance(a::Array(UInt128), b::Array(UInt128)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistance(a::Array(UInt256), b::Array(UInt256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistance(a::Array(Int8), b::Array(Int8)) != expected) AS Int8,
    countIf(arrayLevenshteinDistance(a::Array(Int16), b::Array(Int16)) != expected) AS Int16,
    countIf(arrayLevenshteinDistance(a::Array(Int32), b::Array(Int32)) != expected) AS Int32,
    countIf(arrayLevenshteinDistance(a::Array(Int64), b::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistance(a::Array(Int128), b::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistance(a::Array(Int256), b::Array(Int256)) != expected) AS Int256,
    countIf(arrayLevenshteinDistance(a::Array(Float32), b::Array(Float32)) != expected) AS Float32,
    countIf(arrayLevenshteinDistance(a::Array(Float64), b::Array(Float64)) != expected) AS Float64,
    countIf(arrayLevenshteinDistance(a::Array(Decimal32(2)), b::Array(Decimal32(2))) != expected) AS Decimal32,
    countIf(arrayLevenshteinDistance(a::Array(Decimal64(3)), b::Array(Decimal64(3))) != expected) AS Decimal64,
    countIf(arrayLevenshteinDistance(a::Array(Decimal128(4)), b::Array(Decimal128(4))) != expected) AS Decimal128,
    countIf(arrayLevenshteinDistance(a::Array(Decimal256(5)), b::Array(Decimal256(5))) != expected) AS Decimal256,
    countIf(arrayLevenshteinDistance(arrayMap(x -> toDateTime64(x, 3, 'UTC'), a), arrayMap(x -> toDateTime64(x, 3, 'UTC'), b)) != expected) AS DateTime64,
    countIf(arrayLevenshteinDistance(arrayMap(x -> toDate(x), a), arrayMap(x -> toDate(x), b)) != expected) AS Date,
    countIf(arrayLevenshteinDistance(arrayMap(x -> toString(x), a), arrayMap(x -> toString(x), b)) != expected) AS String,
    countIf(arrayLevenshteinDistance(arrayMap(x -> toFixedString(toString(x), 2), a), arrayMap(x -> toFixedString(toString(x), 2), b)) != expected) AS FixedString,
    countIf(arrayLevenshteinDistance(arrayMap(x -> nullIf(x, 7), a), arrayMap(x -> nullIf(x, 7), b)) != expected) AS Nullable,
    countIf(arrayLevenshteinDistance(arrayMap(x -> toLowCardinality(toString(x)), a), arrayMap(x -> toLowCardinality(toString(x)), b)) != expected) AS LowCardinality,
    countIf(arrayLevenshteinDistance(arrayMap(x -> (x, toString(x)), a), arrayMap(x -> (x, toString(x)), b)) != expected) AS Tuple,
    countIf(arrayLevenshteinDistance(arrayMap(x -> range(x), a), arrayMap(x -> range(x), b)) != expected) AS Array
FROM numbers(35);

SELECT '--- weights whose sum does not fit in Int64: the result does not depend on their type ---';
WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (4611686018427387904 + (x * 3 + number) % 5), range(number % 7)) AS wa,
    arrayMap(x -> (4611686018427387904 + (x * 2 + number) % 4), range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) AS expected
SELECT
    round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> -(4611686018427387904 + (x * 3 + number) % 5), range(number % 7)) AS wa,
    arrayMap(x -> -(4611686018427387904 + (x * 2 + number) % 4), range(intDiv(number, 7) % 5)) AS wb,
    arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) AS expected
SELECT
    round(sum(expected), 3),
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arrayLevenshteinDistanceWeighted(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> (4611686018427387904 + (x * 3 + number) % 5), range(number % 7)) AS wa,
    arrayMap(x -> (4611686018427387904 + (x * 2 + number) % 4), range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) AS expected
SELECT
    round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(UInt64), wb::Array(UInt64)) != expected) AS UInt64,
    countIf(arraySimilarity(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arraySimilarity(a, b, wa::Array(UInt128), wb::Array(UInt128)) != expected) AS UInt128,
    countIf(arraySimilarity(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arraySimilarity(a, b, wa::Array(UInt256), wb::Array(UInt256)) != expected) AS UInt256,
    countIf(arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256
FROM numbers(35);

WITH
    arrayMap(x -> toUInt8((x * 7 + number * 3) % 3), range(number % 7)) AS a,
    arrayMap(x -> toUInt8((x * 5 + number) % 3), range(intDiv(number, 7) % 5)) AS b,
    arrayMap(x -> -(4611686018427387904 + (x * 3 + number) % 5), range(number % 7)) AS wa,
    arrayMap(x -> -(4611686018427387904 + (x * 2 + number) % 4), range(intDiv(number, 7) % 5)) AS wb,
    arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) AS expected
SELECT
    round(sum(expected), 3),
    countIf(arraySimilarity(a, b, wa::Array(Int64), wb::Array(Int64)) != expected) AS Int64,
    countIf(arraySimilarity(a, b, wa::Array(Int128), wb::Array(Int128)) != expected) AS Int128,
    countIf(arraySimilarity(a, b, wa::Array(Int256), wb::Array(Int256)) != expected) AS Int256
FROM numbers(35);

SELECT '--- weights of type BFloat16 ---';
SELECT arrayLevenshteinDistanceWeighted([1, 2], [3, 4], [1, 2]::Array(BFloat16), [3, 4]::Array(BFloat16));
SELECT arrayLevenshteinDistanceWeighted(['a', 'b'], ['a', 'c'], [1, 2]::Array(BFloat16), [3, 4]::Array(BFloat16));
SELECT arraySimilarity([1, 2], [3, 2], [1, 2]::Array(BFloat16), [3, 4]::Array(BFloat16));
SELECT arrayLevenshteinDistanceWeighted(a, b, wa, wb), arraySimilarity(a, b, wa, wb), toTypeName(wa)
FROM (SELECT [1, 2, number] AS a, [number, 2] AS b, [1, 2, number]::Array(BFloat16) AS wa, [0.5, number]::Array(BFloat16) AS wb FROM numbers(3));

SELECT '--- floating point elements are compared as numbers: NaN is not equal to NaN, zero is equal to negative zero ---';
SELECT arrayLevenshteinDistanceWeighted([nan, 0.], [nan, -0.], [1., 2.], [4., 8.]);
SELECT arrayLevenshteinDistanceWeighted([0., 1.], [-0., 1.], [1., 2.], [4., 8.]);
SELECT arrayLevenshteinDistanceWeighted([toFloat32(nan), 0.], [toFloat32(nan), -0.], [1, 2], [4, 8]);
SELECT arrayLevenshteinDistance([nan, 0.], [nan, -0.]), arrayLevenshteinDistance([0., 1.], [-0., 1.]);

-- Matching the last equal element can cost more than inserting or deleting it.
SELECT arrayLevenshteinDistanceWeighted([0], [0, 0], [1], [3, 1]), arraySimilarity([0], [0, 0], [1], [3, 1]);
SELECT arrayLevenshteinDistanceWeighted(['a', 'a'], ['b', 'a'], [3., 1.], [1., 1.]);
