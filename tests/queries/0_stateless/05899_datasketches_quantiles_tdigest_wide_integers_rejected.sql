-- Tags: no-fasttest
-- no-fasttest: requires datasketches library

-- The quantiles and TDigest sketches store `Float64` values. 128-bit and 256-bit integers are rejected,
-- because adjacent large values (e.g. 9007199254740992 and 9007199254740993) would silently collapse
-- into the same sketch item.

SELECT serializedQuantiles(toInt128(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedQuantiles(toUInt128(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedQuantiles(toInt256(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedQuantiles(toUInt256(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT serializedTDigest(toInt128(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedTDigest(toUInt128(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedTDigest(toInt256(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT serializedTDigest(toUInt256(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Integers of at most 64 bits and floating-point numbers are still accepted.
SELECT percentileFromQuantiles(serializedQuantiles(toInt64(number)), 0.5) FROM numbers(11);
SELECT percentileFromQuantiles(serializedQuantiles(toUInt8(number)), 0.5) FROM numbers(11);
SELECT percentileFromQuantiles(serializedQuantiles(toFloat32(number)), 0.5) FROM numbers(11);
SELECT percentileFromTDigest(serializedTDigest(toUInt64(number)), 0.5) FROM numbers(11);
SELECT percentileFromTDigest(serializedTDigest(toInt16(number)), 0.5) FROM numbers(11);
SELECT percentileFromTDigest(serializedTDigest(toFloat64(number)), 0.5) FROM numbers(11);

-- An explicit conversion makes the lossy cast visible in the query.
SELECT percentileFromQuantiles(serializedQuantiles(toFloat64(toUInt256(number))), 0.5) FROM numbers(11);
SELECT percentileFromTDigest(serializedTDigest(toFloat64(toInt128(number))), 0.5) FROM numbers(11);
