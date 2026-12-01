-- The 512-bit types must not change what the operations on narrower types return:
-- a 512-bit result appears only when an argument is 512-bit, or where there was an error before.

SELECT '-- arithmetic on 256-bit integers';
SELECT
    toTypeName(toInt256(1) + toInt256(1)),
    toTypeName(toUInt256(1) + toUInt256(1)),
    toTypeName(toUInt256(1) + toInt8(1)),
    toTypeName(toUInt256(1) - toUInt256(1)),
    toTypeName(toInt256(1) * toUInt128(1)),
    toTypeName(intDiv(toUInt256(1), toInt256(1))),
    toTypeName(toInt256(1) % toInt8(1)),
    toTypeName(-toUInt256(1)),
    toTypeName(abs(toInt256(-1))),
    toTypeName(bitNot(toUInt256(1))),
    toTypeName(bitAnd(toUInt256(1), toInt8(1)))
FORMAT Vertical;

SELECT '-- arithmetic on 256-bit decimals';
SELECT
    toTypeName(toDecimal256('1', 10) + toDecimal256('1', 20)),
    toTypeName(toDecimal256('1', 10) * toDecimal256('1', 20)),
    toTypeName(toDecimal256('1', 10) / toDecimal256('1', 20)),
    toTypeName(toDecimal256('1', 10) + toDecimal32('1', 2)),
    toTypeName(toDecimal256('1', 10) * toInt256(2)),
    toTypeName(toDecimal128('1', 10) * toDecimal128('1', 20)),
    toTypeName(multiplyDecimal(toDecimal256('1', 10), toDecimal256('1', 20))),
    toTypeName(divideDecimal(toDecimal64('1', 10), toDecimal32('1', 2), 30)),
    toTypeName(round(toDecimal256('1.5', 10), 2))
FORMAT Vertical;
-- The scale of a product of two 256-bit decimals is still limited by 76 digits.
SELECT toDecimal256('1', 40) * toDecimal256('1', 40); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT multiplyDecimal(toDecimal256('1', 10), toDecimal256('1', 20), 77); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT multiplyDecimal(toDecimal256(repeat('9', 40), 0), toDecimal256(repeat('9', 40), 0)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- aggregate functions';
SELECT
    toTypeName(sum(toInt256(number))),
    toTypeName(sum(toUInt256(number))),
    toTypeName(sum(toDecimal256('1', 10))),
    toTypeName(sum(toDecimal64('1', 10))),
    toTypeName(avg(toDecimal256('1', 10))),
    toTypeName(max(toInt256(number))),
    toTypeName(quantileExact(toDecimal256('1', 10))),
    toTypeName(arraySum([toDecimal256('1', 10)])),
    toTypeName(arraySum([toInt256(1)])),
    toTypeName(arrayDifference([toUInt256(1)])),
    toTypeName(sumMap([1], [toDecimal256('1', 10)]))
FROM numbers(2)
FORMAT Vertical;

SELECT '-- common types';
SELECT
    toTypeName([toInt256(1), toInt8(1)]),
    toTypeName([toUInt256(1), toUInt8(1)]),
    toTypeName([toInt128(1), toUInt64(1)]),
    toTypeName([toInt128(1), toUInt128(1)]),
    toTypeName([toDecimal256('1', 10), toDecimal32('1', 2)]),
    toTypeName(if(1, toDecimal256('1', 10), toInt64(1))),
    toTypeName(if(1, toInt256(1), toUInt128(1)))
FORMAT Vertical;
-- These used to have no common type, as no signed type could hold the unsigned values.
SELECT toTypeName([toInt256(1), toUInt256(1)]), toTypeName([toInt8(-1), toUInt256(1)]), toTypeName(least(toUInt256(1), toInt8(-1)));
SELECT [toInt256(-1), toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')];

SELECT '-- types of declarations and literals';
SELECT toTypeName(CAST('1' AS Decimal(76, 0))), toTypeName(CAST('1' AS Decimal(39, 0))), toTypeName(toDecimal256('1', 76)), toTypeName(CAST(1 AS Int256));
SELECT toTypeName(115792089237316195423570985008687907853269984665640564039457584007913129639935), toTypeName(1157920892373161954235709850086879078532699846656405640394575840079131296399350);
SELECT toTypeName(123456789012345678901234567890123456789.5), toTypeName(-57896044618658097711785492504343953926634992332820282019728792003956564819968);

SELECT '-- the size of aggregate function states';
-- The states of these functions hold a value in place, and the 512-bit types must not make them larger for the other types.
SELECT byteSize(minState(toUInt8(1))) <= 64, byteSize(anyState('a')) <= 64, byteSize(argMaxState(toUInt8(1), toUInt8(1))) <= 128;
