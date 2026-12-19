-- The 512-bit types must not change what the operations on narrower types return:
-- a 512-bit result appears only when an argument is 512-bit, or where there was an error before.
-- The exception is the product of two decimals: it is exact, so it is wider than its arguments
-- (see `06314_decimal_multiplication_result_type`). Here it is checked with the type of the result as it was.

SELECT '-- arithmetic on 256-bit integers';
SELECT
    toTypeName(toInt256(1) + toInt256(1)) AS plus_signed,
    toTypeName(toUInt256(1) + toUInt256(1)) AS plus_unsigned,
    toTypeName(toUInt256(1) + toInt8(1)) AS plus_mixed,
    toTypeName(toUInt256(1) - toUInt256(1)) AS minus_unsigned,
    toTypeName(toInt256(1) * toUInt128(1)) AS multiply_mixed,
    toTypeName(intDiv(toUInt256(1), toInt256(1))) AS int_div,
    toTypeName(toInt256(1) % toInt8(1)) AS modulo,
    toTypeName(-toUInt256(1)) AS negate,
    toTypeName(abs(toInt256(-1))) AS abs,
    toTypeName(bitNot(toUInt256(1))) AS bit_not,
    toTypeName(bitAnd(toUInt256(1), toInt8(1))) AS bit_and
FORMAT Vertical;

SELECT '-- arithmetic on 256-bit decimals';
SELECT
    toTypeName(toDecimal256('1', 10) + toDecimal256('1', 20)) AS plus,
    toTypeName(toDecimal256('1', 10) * toDecimal256('1', 20)) AS multiply,
    toTypeName(toDecimal256('1', 20) / toDecimal256('1', 10)) AS divide,
    toTypeName(toDecimal256('1', 10) + toDecimal32('1', 2)) AS plus_narrow,
    toTypeName(toDecimal256('1', 10) * toInt256(2)) AS multiply_integer,
    toTypeName(toDecimal128('1', 10) * toDecimal128('1', 20)) AS multiply_128,
    toTypeName(multiplyDecimal(toDecimal256('1', 10), toDecimal256('1', 20))) AS multiply_decimal,
    toTypeName(divideDecimal(toDecimal64('1', 10), toDecimal32('1', 2), 30)) AS divide_decimal,
    toTypeName(round(toDecimal256('1.5', 10), 2)) AS round
FORMAT Vertical
SETTINGS decimal_multiplication_extends_precision = 0;
-- The scale of such a product of two 256-bit decimals is still limited by 76 digits.
SELECT toDecimal256('1', 40) * toDecimal256('1', 40) SETTINGS decimal_multiplication_extends_precision = 0; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT multiplyDecimal(toDecimal256('1', 10), toDecimal256('1', 20), 77); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT multiplyDecimal(toDecimal256(repeat('9', 40), 0), toDecimal256(repeat('9', 40), 0)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- aggregate functions';
SELECT
    toTypeName(sum(toInt256(number))) AS sum_signed,
    toTypeName(sum(toUInt256(number))) AS sum_unsigned,
    toTypeName(sum(toDecimal256('1', 10))) AS sum_decimal,
    toTypeName(sum(toDecimal64('1', 10))) AS sum_decimal_64,
    toTypeName(avg(toDecimal256('1', 10))) AS avg_decimal,
    toTypeName(max(toInt256(number))) AS max,
    toTypeName(quantileExact(toDecimal256('1', 10))) AS quantile,
    toTypeName(arraySum([toDecimal256('1', 10)])) AS array_sum_decimal,
    toTypeName(arraySum([toInt256(1)])) AS array_sum,
    toTypeName(arrayDifference([toUInt256(1)])) AS array_difference,
    toTypeName(sumMap([1], [toDecimal256('1', 10)])) AS sum_map
FROM numbers(2)
FORMAT Vertical;

SELECT '-- common types';
SELECT
    toTypeName([toInt256(1), toInt8(1)]) AS signed,
    toTypeName([toUInt256(1), toUInt8(1)]) AS unsigned,
    toTypeName([toInt128(1), toUInt64(1)]) AS mixed_128_64,
    toTypeName([toInt128(1), toUInt128(1)]) AS mixed_128,
    toTypeName([toDecimal256('1', 10), toDecimal32('1', 2)]) AS decimals,
    toTypeName(if(1, toDecimal256('1', 10), toInt64(1))) AS decimal_and_integer,
    toTypeName(if(1, toInt256(1), toUInt128(1))) AS mixed_256_128
FORMAT Vertical;
-- No signed type holds every value of `UInt256`, and no decimal of 76 digits holds these: the 512-bit types do not step in.
SELECT
    toTypeName([toInt256(1), toUInt256(1)]) AS mixed_256,
    toTypeName(if(1, toUInt256(1), toInt64(1))) AS mixed_256_64,
    toTypeName([toDecimal256('1', 60), toInt64(1)]) AS decimal_and_integer
FORMAT Vertical;
SELECT least(toUInt256(1), toInt8(-1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- the alternative of a Variant that a text is read as';
SELECT variantType(CAST('(1,2)' AS Variant(Tuple(Int8, Float32), Tuple(Int128, UInt128)))), variantType(CAST('5' AS Variant(UInt256, Decimal32(1), Float64))),
    variantType(CAST('[1]' AS Variant(Array(Int256), Array(Decimal256(1))))), variantType(CAST('(1,2,3)' AS Variant(Tuple(UInt8, UInt256, Float64), Tuple(Int256, Decimal64(1), UInt8))));

SELECT '-- types of declarations and literals';
SELECT toTypeName(CAST('1' AS Decimal(76, 0))), toTypeName(CAST('1' AS Decimal(39, 0))), toTypeName(toDecimal256('0', 76)), toTypeName(CAST(1 AS Int256));
SELECT toTypeName(115792089237316195423570985008687907853269984665640564039457584007913129639935), toTypeName(1157920892373161954235709850086879078532699846656405640394575840079131296399350);
SELECT toTypeName(123456789012345678901234567890123456789.5), toTypeName(-57896044618658097711785492504343953926634992332820282019728792003956564819968);
