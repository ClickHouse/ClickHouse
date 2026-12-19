-- `multiplyDecimal` is the multiplication operator with the result brought to the requested scale:
-- the excessive digits of the fraction are discarded, as the conversion of a decimal to a smaller scale does.

SELECT 'The same as the product converted to the scale';
SELECT
    multiplyDecimal(toDecimal64(-12.647987876, 9), toDecimal64(123.967645643, 9)) AS a,
    CAST(toDecimal64(-12.647987876, 9) * toDecimal64(123.967645643, 9) AS Decimal(76, 9)) AS b,
    a = b, toTypeName(a);
SELECT multiplyDecimal(toDecimal32(0.19, 2), toDecimal32(0.19, 2), 3), multiplyDecimal(toDecimal32(-0.19, 2), toDecimal32(0.19, 2), 3), multiplyDecimal(toDecimal32(0.19, 2), toDecimal32(-0.19, 2), 0);
SELECT multiplyDecimal(toDecimal32(1.5, 1), toDecimal32(1.5, 1), 10) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal256('1.5', 40), toDecimal256('-2.5', 40)) AS a, toTypeName(a), multiplyDecimal(toDecimal256('1.5', 40), toDecimal256('-2.5', 40), 75) AS b, toTypeName(b);

SELECT 'Pseudo-random values: the number of the rows that differ';
SELECT
    countIf(multiplyDecimal(a64, b64) != CAST(a64 * b64 AS Decimal(76, 9))),
    countIf(multiplyDecimal(a64, b64, 0) != CAST(a64 * b64 AS Decimal(76, 0))),
    countIf(multiplyDecimal(a64, b64, 18) != CAST(a64 * b64 AS Decimal(76, 18))),
    countIf(multiplyDecimal(a64, b64, 30) != CAST(a64 * b64 AS Decimal(76, 30))),
    countIf(multiplyDecimal(a64, b32, 3) != CAST(a64 * b32 AS Decimal(76, 3))),
    countIf(multiplyDecimal(b32, a128, 7) != CAST(a128 * b32 AS Decimal(76, 7))),
    countIf(multiplyDecimal(a128, b128) != CAST(a128 * b128 AS Decimal(76, 18))),
    countIf(multiplyDecimal(a128, b128, 1) != CAST(a128 * b128 AS Decimal(76, 1))),
    countIf(multiplyDecimal(a128, b128, 35) != CAST(a128 * b128 AS Decimal(76, 35))),
    countIf(multiplyDecimal(a256, b128, 20) != CAST(a256 * b128 AS Decimal(76, 20))),
    countIf(multiplyDecimal(a256, a256, 5) != CAST(a256 * a256 AS Decimal(76, 5))),
    countIf(multiplyDecimal(a256, toDecimal512(b64, 9), 12) != CAST(a256 * b64 AS Decimal(153, 12))),
    countIf(multiplyDecimal(materialize(toDecimal64(-123456.789, 3)), b128, 4) != CAST(toDecimal64(-123456.789, 3) * b128 AS Decimal(76, 4))),
    countIf(multiplyDecimal(a128, toDecimal32(-3.25, 2), 2) != CAST(a128 * toDecimal32(-3.25, 2) AS Decimal(76, 2)))
FROM
(
    -- The integers of random magnitudes and signs, taken as the values of decimals with a scale.
    SELECT
        reinterpret(toInt64(bitShiftRight(cityHash64(number, 1), 1 + number % 63)) * if(number % 2 = 0, 1, -1), 'Decimal(18, 9)') AS a64,
        reinterpret(toInt64(bitShiftRight(cityHash64(number, 2), 1 + intDiv(number, 63) % 63)) * if(number % 4 < 2, 1, -1), 'Decimal(18, 9)') AS b64,
        reinterpret(toInt32(toInt32(bitShiftRight(toUInt32(cityHash64(number, 3) % 4294967296), 1 + number % 31)) * if(number % 4 < 2, 1, -1)), 'Decimal(9, 4)') AS b32,
        reinterpret(toInt128(bitShiftRight(reinterpretAsUInt128(sipHash128(number, 4)), 1 + number % 127)) * if(number % 2 = 0, 1, -1), 'Decimal(38, 18)') AS a128,
        reinterpret(toInt128(bitShiftRight(reinterpretAsUInt128(sipHash128(number, 5)), 1 + intDiv(number, 127) % 127)) * if(number % 4 < 2, 1, -1), 'Decimal(38, 18)') AS b128,
        -- Up to 126 bits, so that the results fit into 76 digits.
        reinterpret(toInt256(bitShiftRight(reinterpretAsUInt128(sipHash128(number, 6)), 2 + number % 126)) * if(number % 2 = 0, 1, -1), 'Decimal(76, 10)') AS a256
    FROM numbers(20000)
);

SELECT 'The exact product is wider than the result';
-- The values of these decimals are 10^150 and 10^102, and their product has 253 digits: more than a 512-bit integer has.
SELECT multiplyDecimal(toDecimal512('1e50', 100), toDecimal512('1e2', 100)) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal512('-1.5e50', 100), toDecimal512('2.5', 100), 50) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal256('1e35', 40), toDecimal256('1e-35', 40)) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal256('-123456789012345678901234567890.123456789', 40), toDecimal256('0.000000000987654321', 40), 5) AS a, toTypeName(a);

SELECT 'A result of more digits than the precision is an overflow';
SELECT multiplyDecimal(toDecimal256('1e30', 40), toDecimal256('1e30', 40)); -- { serverError DECIMAL_OVERFLOW }
SELECT multiplyDecimal(toDecimal256('1e30', 6), toDecimal256('1e39', 6), 6) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal256('1e30', 6), toDecimal256('1e40', 6), 6); -- { serverError DECIMAL_OVERFLOW }
SELECT multiplyDecimal(toDecimal256('-1e30', 6), materialize(toDecimal256('1e40', 6)), 6); -- { serverError DECIMAL_OVERFLOW }
SELECT multiplyDecimal(toDecimal64(1, 0), toDecimal64(1, 0), 76) AS a; -- { serverError DECIMAL_OVERFLOW }
SELECT multiplyDecimal(toDecimal64(1, 0), toDecimal64(1, 0), 75) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal512('1e100', 0), toDecimal512('1e52', 0)) AS a, toTypeName(a);
SELECT multiplyDecimal(toDecimal512('1e100', 0), toDecimal512('1e53', 0)); -- { serverError DECIMAL_OVERFLOW }

SELECT 'Zero and the discarded digits';
SELECT multiplyDecimal(toDecimal64(0, 5), toDecimal64(-5, 5)), multiplyDecimal(toDecimal32(-0.1, 1), toDecimal32(0.1, 1)), multiplyDecimal(toDecimal32(-0.9, 1), toDecimal32(0.9, 1), 0), multiplyDecimal(toDecimal32(0.9, 1), toDecimal32(0.9, 1), 1);
