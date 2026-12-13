-- The scaled dividend crosses the signed 128-bit boundary within one block.
SELECT divideDecimal(a, toDecimal128('-3', 0), 20)
FROM (SELECT arrayJoin([toDecimal128('999999999999999999', 0), toDecimal128('2000000000000000000', 0)]) AS a);

-- Reduce the scale before dividing. Truncate toward zero for both signs.
SELECT divideDecimal(toDecimal128('-19.999', 12), toDecimal32(-3, 0), 1);
SELECT divideDecimal(toDecimal128('-19.999', 12), toDecimal32(3, 0), 1);

-- The magnitude of a signed minimum needs an unsigned value or a wider type.
SELECT divideDecimal(toDecimal64(bitShiftLeft(toInt64(1), 63), 0), toDecimal32(-1, 0), 0);
SELECT divideDecimal(toDecimal128(bitShiftLeft(toInt128(1), 127), 0), toDecimal32(-1, 0), 0);
WITH toDecimal256(bitShiftLeft(toInt256(1), 255), 0) AS x
SELECT divideDecimal(x, x, 12), divideDecimal(x, toDecimal32(-10, 0), 0);
WITH toDecimal512(bitShiftLeft(toInt512(1), 511), 0) AS x
SELECT divideDecimal(x, x, 12), divideDecimal(x, toDecimal32(-10, 0), 0);

-- The scaled dividend exceeds the result width, but the quotient fits.
SELECT divideDecimal(toDecimal256('-1234567890123456789012345678901234567890', 0), toDecimal256('7', 40), 30);
SELECT divideDecimal(toDecimal512(1, 0), toDecimal512('-3', 110), 110);

-- Check the precision boundary with and without a scale shift above 76.
SELECT divideDecimal(toDecimal256(1, 0), toDecimal256(2, 0), 76);
SELECT divideDecimal(toDecimal256(1, 0), toDecimal256(1, 0), 76); -- { serverError DECIMAL_OVERFLOW }
SELECT divideDecimal(toDecimal256(1, 0), toDecimal256('0.0000000000000000000000000000000000010001', 40), 40);
SELECT divideDecimal(toDecimal256(1, 0), toDecimal256('0.000000000000000000000000000000000001', 40), 40); -- { serverError DECIMAL_OVERFLOW }
SELECT divideDecimal(toDecimal512(-1, 0), toDecimal512(1, 100), 153); -- { serverError DECIMAL_OVERFLOW }
SELECT divideDecimal(toDecimal64(0, 3), toDecimal128(0, 2)); -- { serverError ILLEGAL_DIVISION }
