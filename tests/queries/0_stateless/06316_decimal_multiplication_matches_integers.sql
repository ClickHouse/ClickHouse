-- The product of two decimals is the product of the integers that store them.
-- Here it is compared with the multiplication of wide integers, which is another implementation,
-- on pseudo-random values of all magnitudes, for every pair of the widths of the arguments.
-- The scale is zero, so the value of a decimal is the integer that stores it.

DROP TABLE IF EXISTS decimal_multiplication_values;

-- The magnitude of a value is random bits shifted to the right by a number that depends on the row,
-- so the values have from one bit to all the bits of the type. The shifts of the two columns of a width
-- make every combination for the widths of up to 128 bits, and combinations with every difference
-- of the lengths that is a multiple of three bits for the wider ones. Every second value is negative.
CREATE TABLE decimal_multiplication_values
(
    n UInt64,
    a32 Decimal(9, 0), b32 Decimal(9, 0),
    a64 Decimal(18, 0), b64 Decimal(18, 0),
    a128 Decimal(38, 0), b128 Decimal(38, 0),
    a256 Decimal(76, 0), b256 Decimal(76, 0),
    a512 Decimal(153, 0), b512 Decimal(153, 0)
)
ENGINE = Memory;

INSERT INTO decimal_multiplication_values
SELECT
    number,
    CAST(toInt32(bitShiftRight(toUInt32(cityHash64(number, 1) % 4294967296), 1 + number % 31)) * if(number % 2 = 0, 1, -1) AS Decimal(9, 0)),
    CAST(toInt32(bitShiftRight(toUInt32(cityHash64(number, 2) % 4294967296), 1 + intDiv(number, 31) % 31)) * if(number % 4 < 2, 1, -1) AS Decimal(9, 0)),
    CAST(toInt64(bitShiftRight(cityHash64(number, 3), 1 + number % 63)) * if(number % 2 = 0, 1, -1) AS Decimal(18, 0)),
    CAST(toInt64(bitShiftRight(cityHash64(number, 4), 1 + intDiv(number, 63) % 63)) * if(number % 4 < 2, 1, -1) AS Decimal(18, 0)),
    CAST(toInt128(bitShiftRight(reinterpretAsUInt128(sipHash128(number, 5)), 1 + number % 127)) * if(number % 2 = 0, 1, -1) AS Decimal(38, 0)),
    CAST(toInt128(bitShiftRight(reinterpretAsUInt128(sipHash128(number, 6)), 1 + intDiv(number, 127) % 127)) * if(number % 4 < 2, 1, -1) AS Decimal(38, 0)),
    CAST(toInt256(bitShiftRight(reinterpretAsUInt256(concat(sipHash128(number, 7), sipHash128(number, 8))), 1 + number % 255)) * if(number % 2 = 0, 1, -1) AS Decimal(76, 0)),
    CAST(toInt256(bitShiftRight(reinterpretAsUInt256(concat(sipHash128(number, 9), sipHash128(number, 10))), 1 + (number + 3 * intDiv(number, 255)) % 255)) * if(number % 4 < 2, 1, -1) AS Decimal(76, 0)),
    -- The product of two 512-bit values must fit into 512 bits, so the magnitudes are below 2^255.
    CAST(toInt512(bitShiftRight(reinterpretAsUInt256(concat(sipHash128(number, 11), sipHash128(number, 12))), 1 + number % 255)) * if(number % 2 = 0, 1, -1) AS Decimal(153, 0)),
    CAST(toInt512(bitShiftRight(reinterpretAsUInt256(concat(sipHash128(number, 13), sipHash128(number, 14))), 1 + (number + 3 * intDiv(number, 255)) % 255)) * if(number % 4 < 2, 1, -1) AS Decimal(153, 0))
FROM numbers(20000);

SELECT 'The values are of all the magnitudes';
SELECT
    count(), countIf(a32 < 0), countIf(a32 < 0 AND b32 < 0),
    max(abs(a32)) > 1000000000, max(abs(a64)) > 4000000000000000000,
    max(abs(a128)) > toDecimal128('1e37', 0), max(abs(a256)) > toDecimal256('1e75', 0), max(abs(a512)) > toDecimal512('1e75', 0),
    countIf(abs(a256) < 10) > 0, countIf(abs(b512) < 10) > 0
FROM decimal_multiplication_values;

SELECT 'Two columns: the number of the rows that differ from the product of integers';
SELECT
    countIf(toInt64(a32 * b32) != toInt64(a32) * toInt64(b32)),
    countIf(toInt128(a64 * b32) != toInt128(a64) * toInt128(b32)),
    countIf(toInt128(a32 * b64) != toInt128(a32) * toInt128(b64)),
    countIf(toInt128(a64 * b64) != toInt128(a64) * toInt128(b64)),
    countIf(toInt256(a128 * b32) != toInt256(a128) * toInt256(b32)),
    countIf(toInt256(a128 * b64) != toInt256(a128) * toInt256(b64)),
    countIf(toInt256(a64 * b128) != toInt256(a64) * toInt256(b128)),
    countIf(toInt256(a128 * b128) != toInt256(a128) * toInt256(b128)),
    countIf(toInt512(a256 * b32) != toInt512(a256) * toInt512(b32)),
    countIf(toInt512(a256 * b64) != toInt512(a256) * toInt512(b64)),
    countIf(toInt512(a256 * b128) != toInt512(a256) * toInt512(b128)),
    countIf(toInt512(a128 * b256) != toInt512(a128) * toInt512(b256)),
    countIf(toInt512(a256 * b256) != toInt512(a256) * toInt512(b256)),
    countIf(toInt512(a512 * b32) != toInt512(a512) * toInt512(b32)),
    countIf(toInt512(a512 * b64) != toInt512(a512) * toInt512(b64)),
    countIf(toInt512(a512 * b128) != toInt512(a512) * toInt512(b128)),
    countIf(toInt512(a512 * b256) != toInt512(a512) * toInt512(b256)),
    countIf(toInt512(a512 * b512) != toInt512(a512) * toInt512(b512))
FROM decimal_multiplication_values;

SELECT 'A column and a constant, of the same width, narrower and wider';
SELECT
    countIf(toInt64(a32 * toDecimal32(-123456789, 0)) != toInt64(a32) * toInt64(-123456789)),
    countIf(toInt128(toDecimal32(-123456789, 0) * a64) != toInt128(a64) * toInt128(-123456789)),
    countIf(toInt128(a32 * toDecimal64(-1234567890123456789, 0)) != toInt128(a32) * toInt128(-1234567890123456789)),
    countIf(toInt128(a64 * toDecimal64(-1234567890123456789, 0)) != toInt128(a64) * toInt128(-1234567890123456789)),
    countIf(toInt256(toDecimal64(-1234567890123456789, 0) * a128) != toInt256(a128) * toInt256(-1234567890123456789)),
    countIf(toInt256(a64 * toDecimal128('-123456789012345678901234567890123456', 0)) != toInt256(a64) * toInt256('-123456789012345678901234567890123456')),
    countIf(toInt256(a128 * toDecimal128('-123456789012345678901234567890123456', 0)) != toInt256(a128) * toInt256('-123456789012345678901234567890123456')),
    countIf(toInt512(toDecimal128('-123456789012345678901234567890123456', 0) * a256) != toInt512(a256) * toInt512('-123456789012345678901234567890123456')),
    countIf(toInt512(a128 * toDecimal256('-1234567890123456789012345678901234567890123456789012345678901234567890', 0)) != toInt512(a128) * toInt512('-1234567890123456789012345678901234567890123456789012345678901234567890')),
    countIf(toInt512(a256 * toDecimal256('-1234567890123456789012345678901234567890123456789012345678901234567890', 0)) != toInt512(a256) * toInt512('-1234567890123456789012345678901234567890123456789012345678901234567890')),
    countIf(toInt512(a512 * toDecimal64(-1234567890123456789, 0)) != toInt512(a512) * toInt512(-1234567890123456789)),
    countIf(toInt512(toDecimal512('-1234567890123456789012345678901234567890123456789012345678901234567890', 0) * a64) != toInt512(a64) * toInt512('-1234567890123456789012345678901234567890123456789012345678901234567890'))
FROM decimal_multiplication_values;

SELECT 'A decimal with an integer: the type of the decimal, checked for an overflow, with values that fit';
SELECT
    countIf(toInt32(a32 * toInt8(n % 2)) != toInt32(a32) * toInt32(n % 2)),
    countIf(toInt64(toInt16(n % 2) * a64) != toInt64(a64) * toInt64(n % 2)),
    countIf(toInt128(toInt64(n % 2000000000) * small128) != toInt128(small128) * toInt128(n % 2000000000)),
    countIf(toInt128(small128 * toUInt32(n)) != toInt128(small128) * toInt128(n)),
    countIf(toInt256(small256 * toInt128(b64)) != toInt256(small256) * toInt256(b64)),
    countIf(toInt256(toUInt64(n) * small256) != toInt256(small256) * toInt256(n)),
    countIf(toInt512(a512 * toInt256(b256)) != toInt512(a512) * toInt512(b256)),
    countIf(toInt512(toInt16(n % 30000) * a512) != toInt512(a512) * toInt512(n % 30000))
FROM
(
    SELECT
        *,
        if(abs(a128) < toDecimal128('1e28', 0), a128, toDecimal128(-3, 0)) AS small128,
        if(abs(a256) < toDecimal256('1e57', 0), a256, toDecimal256(-3, 0)) AS small256
    FROM decimal_multiplication_values
);

SELECT 'The result of the width of the widest argument: the same, modulo two to the power of the width';
SET decimal_multiplication_extends_precision = 0, decimal_check_overflow = 0;
SELECT
    countIf(toInt32(a32 * b32) != toInt32(toInt32(a32) * toInt32(b32))),
    countIf(toInt64(a64 * b32) != toInt64(a64) * toInt64(b32)),
    countIf(toInt64(a64 * b64) != toInt64(a64) * toInt64(b64)),
    countIf(toInt128(a128 * b32) != toInt128(a128) * toInt128(b32)),
    countIf(toInt128(a64 * b128) != toInt128(a64) * toInt128(b128)),
    countIf(toInt128(a128 * b128) != toInt128(a128) * toInt128(b128)),
    countIf(toInt256(a256 * b64) != toInt256(a256) * toInt256(b64)),
    countIf(toInt256(a128 * b256) != toInt256(a128) * toInt256(b256)),
    countIf(toInt256(a256 * b256) != toInt256(a256) * toInt256(b256))
FROM decimal_multiplication_values;

SELECT 'The same with the check, for the values that fit';
SET decimal_check_overflow = 1;
SELECT
    countIf(toInt32(s32 * t32) != toInt32(s32) * toInt32(t32)),
    countIf(toInt64(s64 * t32) != toInt64(s64) * toInt64(t32)),
    countIf(toInt64(s64 * t64) != toInt64(s64) * toInt64(t64)),
    countIf(toInt128(s128 * t32) != toInt128(s128) * toInt128(t32)),
    countIf(toInt128(s64 * t128) != toInt128(s64) * toInt128(t128)),
    countIf(toInt128(s128 * t128) != toInt128(s128) * toInt128(t128)),
    countIf(toInt256(s256 * t64) != toInt256(s256) * toInt256(t64)),
    countIf(toInt256(s128 * t256) != toInt256(s128) * toInt256(t256)),
    countIf(toInt256(s256 * t256) != toInt256(s256) * toInt256(t256)),
    countIf(s32 != -3), countIf(s64 != -3), countIf(s128 != -3), countIf(s256 != -3)
FROM
(
    -- A value that is too large for the product to fit is replaced.
    SELECT
        if(abs(a32) < 30000, a32, toDecimal32(-3, 0)) AS s32, if(abs(b32) < 30000, b32, toDecimal32(-3, 0)) AS t32,
        if(abs(a64) < 2000000000, a64, toDecimal64(-3, 0)) AS s64, if(abs(b64) < 2000000000, b64, toDecimal64(-3, 0)) AS t64,
        if(abs(a128) < toDecimal128('1e18', 0), a128, toDecimal128(-3, 0)) AS s128, if(abs(b128) < toDecimal128('1e18', 0), b128, toDecimal128(-3, 0)) AS t128,
        if(abs(a256) < toDecimal256('1e37', 0), a256, toDecimal256(-3, 0)) AS s256, if(abs(b256) < toDecimal256('1e37', 0), b256, toDecimal256(-3, 0)) AS t256
    FROM decimal_multiplication_values
);

DROP TABLE decimal_multiplication_values;
