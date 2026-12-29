-- `mortonEncode128` and `hilbertEncode128` encode two coordinates of up to 64 bits each.

SELECT mortonEncode128(1, 2), hilbertEncode128(3, 4), mortonDecode128(9), hilbertDecode128(31);
SELECT toTypeName(mortonEncode128(1, 2)), toTypeName(hilbertDecode128(31));

-- For unsigned coordinates below 2^32, the codes are equal to the codes of the 64-bit curves.
SELECT countIf(mortonEncode128(x, y) != mortonEncode(x, y)), countIf(hilbertEncode128(x, y) != hilbertEncode(x, y))
FROM (SELECT intHash32(number) AS x, intHash32(number + 100000) AS y FROM numbers(100000));

-- Decoding inverts encoding for any 64-bit coordinates.
SELECT countIf(mortonDecode128(mortonEncode128(x, y)) != (x, y)), countIf(hilbertDecode128(hilbertEncode128(x, y)) != (x, y))
FROM (SELECT intHash64(number) AS x, intHash64(number + 100000) AS y FROM numbers(100000));

SELECT hex(mortonEncode128(18446744073709551615, 0)), hex(hilbertEncode128(18446744073709551615, 18446744073709551615));
SELECT mortonDecode128(mortonEncode128(4294967296, 1)), hilbertDecode128(hilbertEncode128(4294967296, 1));

-- Flipping the sign bit preserves the order along one axis. The decoder returns the transformed value.
SELECT mortonEncode128(toInt64(-1), 0) < mortonEncode128(toInt64(0), 0), mortonEncode128(toInt8(-128), 0) = mortonEncode128(toInt64(-128), 0);
SELECT hilbertDecode128(hilbertEncode128(toInt8(-1), toInt64(1)));
SELECT arraySort(x -> mortonEncode128(x, 0), [toDateTime64('2000-01-01 00:00:00.002', 3, 'UTC'), toDateTime64('1960-01-01', 3, 'UTC'), toDateTime64('2000-01-01 00:00:00.001', 3, 'UTC')]);
SELECT mortonEncode128(toDate('2000-01-01'), toDateTime('2000-01-01 00:00:00', 'UTC')) = mortonEncode128(toUInt16(10957), toUInt32(946684800));
SELECT mortonEncode128(toDate32('1960-01-01'), 0) = mortonEncode128(toInt32(-3653), 0);

-- The functions also accept `Nullable`, `LowCardinality` and constant arguments.
SELECT mortonEncode128(NULL, 1), hilbertEncode128(toLowCardinality(toUInt8(3)), materialize(4));
SELECT mortonDecode128(mortonEncode128(materialize(toUInt64(5)), 7)), hilbertDecode128(hilbertEncode128(5, materialize(toInt8(-7))));
SELECT hilbertDecode128(toUInt32(31)), mortonDecode128(materialize(toUInt128(9)));

SELECT mortonEncode128(1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT mortonEncode128(1, 2, 3); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT hilbertEncode128(1.5, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hilbertEncode128(toUInt128(1), 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hilbertEncode128('a', 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mortonDecode128(toInt128(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mortonDecode128(2, 9); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
