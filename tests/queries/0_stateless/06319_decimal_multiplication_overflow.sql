-- The multiplication of decimals detects an overflow exactly, for every width of the type.
-- It was not detected for the types wider than 64 bits: the result was silently wrong.

SELECT 'A product with Decimal512 has the maximum precision, so it can overflow';
SELECT toDecimal512('1e76', 0) * toDecimal512('1e77', 0) AS c, toTypeName(c);
SELECT toDecimal512('1e80', 0) * toDecimal512('1e80', 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512('1e80', 0) * materialize(toDecimal512('1e80', 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512('1e150', 0) * toDecimal64(100000, 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512('1e150', 0) * toDecimal32(1000, 0) AS c, toTypeName(c);

SELECT 'The minimum of the type fits, and its absolute value does not';
WITH CAST(bitShiftLeft(toInt512(1), 255) AS Decimal(153, 0)) AS a, CAST(bitShiftLeft(toInt512(1), 256) AS Decimal(153, 0)) AS b
SELECT -a * b = CAST(bitShiftLeft(toInt512(1), 511) AS Decimal(153, 0)), -a * b < 0, toTypeName(-a * b);
WITH CAST(bitShiftLeft(toInt512(1), 255) AS Decimal(153, 0)) AS a, CAST(bitShiftLeft(toInt512(1), 256) AS Decimal(153, 0)) AS b
SELECT a * b; -- { serverError DECIMAL_OVERFLOW }

SELECT 'Values beyond the declared precision';
SELECT CAST(20000 AS Decimal(4, 0)) * CAST(20000 AS Decimal(4, 0)) AS c, toTypeName(c);
SELECT CAST(200000 AS Decimal(4, 0)) * CAST(200000 AS Decimal(4, 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(200000 AS Decimal(4, 0)) * materialize(CAST(200000 AS Decimal(4, 0))); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(1000000000000000 AS Decimal(10, 0)) * CAST(1000 AS Decimal(8, 0)) AS c, toTypeName(c);
SELECT CAST(1000000000000000 AS Decimal(10, 0)) * CAST(100000 AS Decimal(8, 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST('1e30' AS Decimal(20, 0)) * CAST(100000000 AS Decimal(18, 0)) AS c, toTypeName(c);
SELECT CAST('1e30' AS Decimal(20, 0)) * CAST(1000000000 AS Decimal(18, 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST('1e30' AS Decimal(19, 0)) * CAST('1e9' AS Decimal(19, 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST('1e60' AS Decimal(40, 0)) * CAST('1e16' AS Decimal(36, 0)) AS c, toTypeName(c);
SELECT CAST('1e60' AS Decimal(40, 0)) * CAST('1e17' AS Decimal(36, 0)); -- { serverError DECIMAL_OVERFLOW }

SELECT 'A decimal with an integer';
SELECT toDecimal128('1e30', 0) * 100000000 AS c, toTypeName(c);
SELECT toDecimal128('1e30', 0) * 1000000000; -- { serverError DECIMAL_OVERFLOW }
SELECT 1000000000 * materialize(toDecimal128('1e30', 0)); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal128('-1e30', 2) * toInt128(1000000) AS c, toTypeName(c);
SELECT toDecimal256('1e70', 0) * 1000000 AS c, toTypeName(c);
SELECT toDecimal256('1e70', 0) * 10000000; -- { serverError DECIMAL_OVERFLOW }
SELECT materialize(toDecimal256('1e70', 0)) * toInt256(10000000); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512('1e150', 0) * 1000 AS c, toTypeName(c);
SELECT toDecimal512('1e150', 0) * 10000; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal64(1e15, 2) * 10 AS c, toTypeName(c);
SELECT toDecimal64(1e15, 2) * 100; -- { serverError DECIMAL_OVERFLOW }

SELECT 'Without the check, the product is cut to the width of the type';
SET decimal_check_overflow = 0;
SELECT CAST(200000 AS Decimal(4, 0)) * CAST(200000 AS Decimal(4, 0));
SELECT CAST(1000000000000000 AS Decimal(10, 0)) * CAST(100000 AS Decimal(8, 0));
SELECT CAST('1e30' AS Decimal(20, 0)) * CAST(1000000000 AS Decimal(18, 0)) = CAST(toInt128('1000000000000000000000000000000') * toInt128(1000000000) AS Decimal(38, 0));
SELECT toDecimal128('1e30', 0) * 1000000000 = CAST(toInt128('1000000000000000000000000000000') * toInt128(1000000000) AS Decimal(38, 0));
SELECT toDecimal64(1e15, 2) * 100;
SET decimal_check_overflow = 1;

SELECT 'The type of the result as it was before the precision was extended';
SET decimal_multiplication_extends_precision = 0;
SELECT toDecimal128('1234567890.123456789', 9) AS a, a * a AS c, toTypeName(c);
SELECT toDecimal128('12345678901234567890.123456789', 9) AS a, a * a; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal256('1234567890123456789012345678901234567890', 0) AS a, materialize(a) * a; -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal256('12345678901234567890123456789012345678', 0) AS a, materialize(a) * a AS c, toTypeName(c);
