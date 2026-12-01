-- The 512-bit integers: limits, text representation, arithmetic, bit operations, comparisons and conversions.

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
    toUInt512('340282366920938463463374607431768211457') AS b
SELECT intDiv(a, b) AS int_div, a % b AS modulo, intDiv(a, b) * b + a % b = a AS consistent, gcd(a, b) AS gcd
FORMAT Vertical;

SELECT toInt512(1) + 1, toInt512(-5) * toInt64(-3), toUInt512(10) - toUInt8(11), toInt256(7) + toInt512(8), toInt512(-100) % 7, intDiv(toUInt512(100), 7);
SELECT toInt512(2) * materialize(toInt512(3)), materialize(toUInt512(2)) + materialize(toUInt8(3)), materialize(toInt512(-7)) - toInt512(7) FROM numbers(2);
SELECT intDiv(toInt512(1), toInt512(0)); -- { serverError ILLEGAL_DIVISION }
SELECT toInt512(1) % toInt512(0); -- { serverError ILLEGAL_DIVISION }
SELECT intDivOrZero(toInt512(1), toInt512(0)), moduloOrZero(toUInt512(1), toUInt512(0));
SELECT sign(toInt512(-5)), sign(toUInt512(5)), sign(toInt512(0)), lcm(toInt512(12), toInt512(18)), gcd(toUInt512(12), toUInt512(18));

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

SELECT '-- arrays';
SELECT [toInt512(1), 2] AS a, toTypeName(a), arraySum(a) AS s, toTypeName(s), arrayMax(a), arrayMin(a), arrayDifference(a) AS d, toTypeName(d), arrayCumSum(a) AS c, toTypeName(c);
SELECT has([toUInt512(1), toUInt512(2)], toUInt512(2)), indexOf([toInt512(-1), toInt512(-2)], toInt512(-2)), arraySort([toInt512(3), toInt512(-3), toInt512(0)]), arrayDistinct([toUInt512(1), toUInt512(1)]);
SELECT arrayMap(x -> x * x, [toInt512(-3), toInt512(4)]), arrayFilter(x -> x > 0, [toInt512(-3), toInt512(4)]), arrayReduce('sum', [toUInt512(1), toUInt512(2)]), arrayElement([toUInt512(5)], 1);
SELECT mapAdd(map(toUInt8(1), toInt512(1)), map(toUInt8(1), toInt512(2))), map(toInt512(1), 'a')[toInt512(1)];

SELECT '-- strings';
SELECT repeat('ab', toUInt512(3)), concat('x', toString(toInt512(-1))), format('{} {}', toUInt512(1), toInt512(-2)), leftPad(toString(toUInt512(7)), 3, '0');

SELECT '-- hashing';
SELECT sipHash64(toUInt512(1)) != sipHash64(toUInt512(2)), cityHash64(toInt512(1)) = cityHash64(materialize(toInt512(1))), length(hex(MD5(toString(toUInt512(1)))));
