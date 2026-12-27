-- The 512-bit integers: limits, text representation, arithmetic, bit operations, comparisons and conversions.

-- The names of the columns in the `Vertical` format are not cut, so that the output is easy to read.
SET output_format_pretty_max_column_name_width_cut_to = 0;

SELECT '-- types';
SELECT toTypeName(toInt512(1)), toTypeName(toUInt512(1)), toTypeName(1::Int512), toTypeName(CAST(1, 'UInt512'));

SELECT '-- limits';
SELECT toInt512('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048');
SELECT toInt512('6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047');
SELECT toUInt512('13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095');
-- The same values, computed rather than parsed.
SELECT bitShiftLeft(toUInt512(1), 511) - 1;
SELECT bitNot(toUInt512(0));
SELECT toInt512(bitShiftLeft(toUInt512(1), 511));
SELECT length(toString(bitNot(toUInt512(0)))), length(toString(toInt512(bitShiftLeft(toUInt512(1), 511))));
-- Every power of ten up to the largest one, printed digit by digit.
SELECT count(), min(length(toString(x)) = number + 1), min(toString(x) = concat('1', repeat('0', number)))
FROM (SELECT number, toUInt512(concat('1', repeat('0', number))) AS x FROM numbers(155));
-- A literal that does not fit into 64 bits keeps all of its digits in a cast.
SELECT CAST(13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095 AS UInt512);
SELECT 6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047::Int512;

SELECT '-- arithmetic';
WITH
    toInt512('123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890') AS a,
    toInt512('-98765432109876543210987654321098765432109876543210') AS b
SELECT a + b AS plus, a - b AS minus, a * b AS multiply, intDiv(a, b) AS int_div, a % b AS modulo, -a AS negate, abs(b) AS abs, a / b AS divide
FORMAT Vertical;

WITH
    toUInt512('13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095') AS a,
    toUInt512('340282366920938463463374607431768211459') AS b
SELECT intDiv(a, b) AS int_div, a % b AS modulo, intDiv(a, b) * b + a % b = a AS consistent, gcd(a, b) AS gcd
FORMAT Vertical;

SELECT toInt512(1) + 1, toInt512(-5) * toInt64(-3), toUInt512(10) - toUInt8(11), toInt256(7) + toInt512(8), toInt512(-100) % 7, intDiv(toUInt512(100), 7);
SELECT toInt512(2) * materialize(toInt512(3)), materialize(toUInt512(2)) + materialize(toUInt8(3)), materialize(toInt512(-7)) - toInt512(7) FROM numbers(2);
SELECT intDiv(toInt512(1), toInt512(0)); -- { serverError ILLEGAL_DIVISION }
SELECT toInt512(1) % toInt512(0); -- { serverError ILLEGAL_DIVISION }
SELECT intDivOrZero(toInt512(1), toInt512(0)), moduloOrZero(toUInt512(1), toUInt512(0));
SELECT sign(toInt512(-5)), sign(toUInt512(5)), sign(toInt512(0)), lcm(toInt512(12), toInt512(18)), gcd(toUInt512(12), toUInt512(18));

SELECT '-- pairs with the other numeric types';
-- A value that takes more than 256 bits, with an argument of another type on either side.
WITH toInt512('2582249878086908589655919172003011874329705792829223512830659356540647622016841194629645353280137831435903171972747505721') AS a
SELECT
    a + toInt8(-7) AS plus_int8,
    toUInt16(60000) + a AS uint16_plus,
    a - toInt128('-170141183460469231731687303715884105727') AS minus_int128,
    toUInt256('1000000000000000000000000000000000000007') - a AS uint256_minus,
    a * toInt32(-2147483647) AS multiply_int32,
    toUInt64(18446744073709551615) * a AS uint64_multiply,
    intDiv(a, toUInt128('340282366920938463463374607431768211455')) AS int_div_uint128,
    a % toInt16(-32767) AS modulo_int16,
    a / toFloat32(2) = a / 2 AS divide_float32
FORMAT Vertical;
WITH bitShiftLeft(toUInt512(1), 400) + 255 AS a
SELECT bitAnd(a, toUInt8(15)), bitOr(toInt16(-256), a), bitXor(a, toUInt256(255)) = bitShiftLeft(toUInt512(1), 400), least(a, toUInt64(5)), greatest(toUInt128(5), a) = a,
    midpoint(a, toUInt8(1)) = bitShiftLeft(toUInt512(1), 399) + 128, toTypeName(bitOr(toInt16(-256), a)), toTypeName(least(a, toUInt64(5)));
SELECT materialize(toInt512(-5)) + materialize(toUInt8(3)), materialize(toUInt512(5)) * toInt8(-3), toUInt256(7) - materialize(toInt512(8)), bitXor(materialize(toUInt512(6)), materialize(toInt64(-1)));

SELECT '-- result types';
SELECT
    toTypeName(toInt512(1) + toInt512(1)),
    toTypeName(toUInt512(1) + toUInt512(1)),
    toTypeName(toUInt512(1) + toInt8(1)),
    toTypeName(toUInt512(1) - toUInt512(1)),
    toTypeName(toInt512(1) * toUInt256(1)),
    toTypeName(intDiv(toInt512(1), toInt8(1))),
    toTypeName(toInt512(1) % toInt8(1)),
    toTypeName(toUInt512(1) / toUInt512(1)),
    toTypeName(-toUInt512(1)),
    toTypeName(abs(toInt512(-1)))
FORMAT Vertical;

SELECT '-- common types';
SELECT toTypeName([toUInt512(1), toUInt8(1)]), toTypeName([toInt512(1), toInt8(1)]), toTypeName([toInt512(1), toUInt256(1)]), toTypeName(if(1, toInt512(1), toUInt64(1)));
-- No signed integer holds every value of `UInt512`, as it is with `UInt256`.
SELECT toTypeName([toUInt512(1), toInt8(1)]), toTypeName([toInt512(1), toUInt512(1)]) SETTINGS use_variant_as_common_type = 1;
SELECT [toUInt512(1), toInt8(1)] SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT least(toUInt512(1), toInt8(-1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- bit operations';
WITH bitShiftLeft(toUInt512(1), 300) AS x
SELECT bitAnd(x, x) = x, bitOr(x, 1) - x, bitXor(x, x), bitShiftRight(x, 300), bitCount(bitNot(toUInt512(0))), bitCount(x - 1), bitCount(toInt512(-1));
SELECT hex(bitShiftLeft(toUInt512(255), 496)), bin(toUInt512(5)), hex(toInt512(-1));
SELECT bitmaskToArray(toUInt512(11)), bitPositionsToArray(bitShiftLeft(toUInt512(1), 500) + 5);
SELECT byteSwap(toUInt512(1)) = bitShiftLeft(toUInt512(1), 504);

SELECT '-- comparisons';
SELECT toInt512(-1) < toUInt512(1), toUInt512(1) = 1, toInt512(5) > toInt256(4), toUInt512(5) < 5.5, toInt512(-1) < toUInt8(0), toUInt512(1) != toUInt512(2);
SELECT least(toInt512(3), toInt512(-3)), greatest(toUInt512(3), toUInt512(7)), least(toInt512(3), 2), greatest(toUInt512(3), toUInt8(9));
SELECT bitShiftLeft(toUInt512(1), 400) > bitShiftLeft(toUInt512(1), 399), bitShiftLeft(toUInt512(1), 400) > toUInt256(1), toInt512(-1) > bitShiftLeft(toUInt512(1), 400);

-- Numbers of the other types are compared by value, whatever the type is.
WITH bitShiftLeft(toInt512(1), 400) AS a
SELECT
    a > toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935'),
    -a < toInt128('-170141183460469231731687303715884105728'),
    a > 1e120, a < 1e121, a > toFloat32(3e38), a < inf, -a > -inf, a != nan, a = nan,
    toUInt512(16777217) > toFloat32(16777216), toUInt512(16777216) = toFloat32(16777216), toInt512(-1) < toUInt64(0),
    a = toDecimal64(1, 2), toUInt512(2) = toDecimal128(2, 10);
SELECT materialize(toInt512(-1)) < materialize(toUInt8(0)), materialize(toUInt512(300)) > toInt16(-300), toInt8(5) = materialize(toUInt512(5)), toFloat32(0.5) < materialize(toInt512(1)),
    [toUInt512(1), toUInt512(2)] = [toUInt8(1), toUInt8(2)], (toInt512(1), 'a') < (toInt8(2), 'a');

-- A `DateTime64` and a `Time64` are compared as numbers of seconds. An integer of any size is compared exactly,
-- the result does not depend on the order of the arguments, and nothing overflows.
WITH toDateTime64('2020-01-01 00:00:01.500', 3, 'UTC') AS t, bitNot(toUInt512(0)) AS big, bitShiftLeft(toInt512(1), 510) AS huge
SELECT big > t, t < big, t > big, big <= t, huge > t, t < huge, -huge < t, t > -huge, t = big, big != t,
    toInt512(1577836801) < t, t > toInt512(1577836801), toUInt512(1577836802) > t, t < toUInt512(1577836802), toInt512(-1) < t, t > toInt512(-1);
WITH toDateTime64(1, 6, 'UTC') AS t
SELECT t < bitNot(toUInt512(0)), bitNot(toUInt512(0)) > t, t = toInt512(1), toUInt512(1) = t, materialize(t) = materialize(toUInt512(1)), materialize(toInt512(2)) > materialize(t)
SETTINGS decimal_check_overflow = 0;
SELECT number, toDateTime64(number, 3, 'UTC') < if(number % 2 = 0, bitNot(toUInt512(0)), toUInt512(1)), if(number % 2 = 0, bitShiftLeft(toInt512(1), 300), toInt512(1)) >= toDateTime64(number, 3, 'UTC')
FROM numbers(4) ORDER BY number;
WITH toTime64('10:00:00.5', 3) AS t
SELECT t > toInt512(36000), toInt512(36001) > t, t < bitNot(toUInt512(0)), bitNot(toUInt512(0)) > t, t = toUInt512(36000), materialize(toInt512(-1)) < materialize(t);

SELECT '-- conditional functions';
SELECT if(number = 0, toInt512(1), toUInt8(2)) AS x, toTypeName(x), multiIf(number = 0, toInt512(-1), number = 1, toInt512(-2), toInt512(-3)) AS y, toTypeName(y) FROM numbers(3);
SELECT ifNull(CAST(NULL AS Nullable(UInt512)), toUInt512(7)), coalesce(NULL, toInt512(-7)), nullIf(toInt512(1), toInt512(1));

SELECT '-- conversions';
SELECT toInt512(1.9), toInt512(-1.9), toInt512('42'), toUInt512(toInt256(-1)) = bitNot(toUInt512(0)), toInt8(toInt512(300)), toInt256(toInt512(-300)), toUInt64(toUInt512(18446744073709551615));
SELECT toFloat64(bitShiftLeft(toUInt512(1), 500)), toFloat64(toInt512(-1024)), toString(toInt512(-7)), toDecimalString(toInt512(42), 2), toDecimalString(toUInt512(42), 3);
SELECT accurateCast(toInt512(100), 'Int8'), accurateCastOrNull(toInt512(300), 'Int8'), accurateCastOrNull(toInt512(-1), 'UInt512'), accurateCast(toUInt256(5), 'Int512');
SELECT accurateCast(toInt512(300), 'Int8'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT toInt512OrZero('abc'), toInt512OrNull('abc'), toInt512OrDefault('abc', toInt512(-1)), toUInt512OrZero('12'), toUInt512OrNull('-1'), toUInt512OrDefault('x', toUInt512(3));
SELECT toInt512('abc'); -- { serverError CANNOT_PARSE_TEXT }
SELECT reinterpretAsUInt512(toUInt128(257)), reinterpretAsInt512(toInt8(-1)), reinterpretAsUInt512(reinterpretAsString(bitShiftLeft(toUInt512(1), 300))) = bitShiftLeft(toUInt512(1), 300);
SELECT toDate(toInt512(19000)), toDateTime(toUInt512(1700000000), 'UTC'), toDateTime64(toInt512(1700000000), 3, 'UTC');

SELECT '-- rounding';
WITH toInt512('123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345') AS x
SELECT round(x, -100), floor(x, -100), ceil(x, -100), round(x, -3), roundBankers(toInt512(25), -1), round(toUInt512(15), -1);
-- The scale of any integer type, constant or not.
SELECT round(toInt512(12345), toInt8(-2)), round(toUInt512(12345), materialize(toUInt64(0))), floor(toInt512(-12345), materialize(toInt16(-3))), ceil(toInt512(12345), toInt32(-2)), trunc(toUInt512(12345), toUInt8(1));
SELECT round(toInt512(1), toUInt64(18446744073709551615)); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- The primality test is implemented for the integers of up to 256 bits, signed and unsigned.
SELECT isProbablePrime(toUInt512(7)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT isProbablePrime(toInt512(-7)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- arrays';
SELECT [toInt512(1), 2] AS a, toTypeName(a), arraySum(a) AS s, toTypeName(s), arrayMax(a), arrayMin(a), arrayDifference(a) AS d, toTypeName(d), arrayCumSum(a) AS c, toTypeName(c);
SELECT has([toUInt512(1), toUInt512(2)], toUInt512(2)), indexOf([toInt512(-1), toInt512(-2)], toInt512(-2)), arraySort([toInt512(3), toInt512(-3), toInt512(0)]), arrayDistinct([toUInt512(1), toUInt512(1)]);
SELECT arrayMap(x -> x * x, [toInt512(-3), toInt512(4)]), arrayFilter(x -> x > 0, [toInt512(-3), toInt512(4)]), arrayReduce('sum', [toUInt512(1), toUInt512(2)]), arrayElement([toUInt512(5)], 1);
SELECT mapAdd(map(toUInt8(1), toInt512(1)), map(toUInt8(1), toInt512(2))), map(toInt512(1), 'a')[toInt512(1)];
-- A function that has a kernel for every pair of types has none for the 512-bit integers.
SELECT mapPopulateSeries([toInt512(1), toInt512(3)], [1, 1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayLevenshteinDistance([toInt512(1), toInt512(2)], [toInt512(1)]), arrayLevenshteinDistanceWeighted([toUInt512(1), toUInt512(2)], [toUInt512(1)], [1, 2], [3]);
SELECT arrayLevenshteinDistanceWeighted(['a'], ['b'], [toInt512(1)], [toInt512(1)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- strings';
SELECT repeat('ab', toUInt512(3)), concat('x', toString(toInt512(-1))), format('{} {}', toUInt512(1), toInt512(-2)), leftPad(toString(toUInt512(7)), 3, '0');

SELECT '-- hashing';
SELECT sipHash64(toUInt512(1)) != sipHash64(toUInt512(2)), cityHash64(toInt512(1)) = cityHash64(materialize(toInt512(1))), length(hex(sipHash128(toUInt512(1))));
