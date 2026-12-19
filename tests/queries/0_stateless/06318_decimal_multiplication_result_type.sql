-- The product of two decimals is exact: the precision of the result is the sum of the precisions of the arguments
-- (the result is wide enough for every product), and the scale is the sum of the scales.

SELECT 'Types of the products of the types with the maximum precision';
SELECT toTypeName(toDecimal32(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal32(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal32(1, 1) * toDecimal128(1, 2)), toTypeName(toDecimal32(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal32(1, 1) * toDecimal512(1, 2));
SELECT toTypeName(toDecimal64(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal64(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal64(1, 1) * toDecimal128(1, 2)), toTypeName(toDecimal64(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal64(1, 1) * toDecimal512(1, 2));
SELECT toTypeName(toDecimal128(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal128(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal128(1, 1) * toDecimal128(1, 2)), toTypeName(toDecimal128(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal128(1, 1) * toDecimal512(1, 2));
SELECT toTypeName(toDecimal256(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal128(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal512(1, 2));
SELECT toTypeName(toDecimal512(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal512(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal512(1, 1) * toDecimal128(1, 2)), toTypeName(toDecimal512(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal512(1, 1) * toDecimal512(1, 2));

SELECT 'Types of the products of the types with a declared precision';
SELECT toTypeName(CAST(1 AS Decimal(5, 2)) * CAST(1 AS Decimal(4, 1)));
SELECT toTypeName(CAST(1 AS Decimal(5, 2)) * CAST(1 AS Decimal(5, 1)));
SELECT toTypeName(CAST(1 AS Decimal(10, 2)) * CAST(1 AS Decimal(8, 2)));
SELECT toTypeName(CAST(1 AS Decimal(10, 2)) * CAST(1 AS Decimal(9, 2)));
SELECT toTypeName(CAST(1 AS Decimal(19, 2)) * CAST(1 AS Decimal(19, 2)));
SELECT toTypeName(CAST(1 AS Decimal(38, 2)) * CAST(1 AS Decimal(1, 0)));
SELECT toTypeName(CAST(1 AS Decimal(76, 2)) * CAST(1 AS Decimal(77, 0)));
SELECT toTypeName(CAST(1 AS Decimal(76, 2)) * CAST(1 AS Decimal(78, 0)));

SELECT 'Products that did not fit into the type of the widest argument';
SELECT toDecimal64(-12.647987876, 9) AS a, toDecimal64(123.967645643, 9) AS b, a * b AS c, toTypeName(c);
SELECT toDecimal64(1, 8) * toDecimal64(1000, 8) AS c, toTypeName(c);
SELECT toDecimal32(4.2, 8) AS a, a * a AS c, toTypeName(c);
SELECT toDecimal64(1.5, 10) * toDecimal64(1.5, 10) AS c, toTypeName(c);
SELECT toDecimal128('123456789012345678.123456789012345678', 18) AS a, a * a AS c, toTypeName(c);
SELECT toDecimal256('1.5', 40) * toDecimal256('2.5', 40) AS c, toTypeName(c);
SELECT toDecimal256('1234567890123456789012345678901234567890', 0) AS a, a * a AS c, toTypeName(c);

SELECT 'The limits of the types';
SELECT toDecimal32(-2147483648, 0) AS a, toDecimal32(2147483647, 0) AS b, a * a, a * b, b * b;
SELECT toDecimal64(-9223372036854775808, 0) AS a, toDecimal64(9223372036854775807, 0) AS b, a * a, a * b, b * b;
SELECT toDecimal128(toInt128('-170141183460469231731687303715884105728'), 0) AS a, toDecimal128(toInt128('170141183460469231731687303715884105727'), 0) AS b, a * a, a * b, b * b;
SELECT toDecimal256(toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968'), 0) AS a, toDecimal256(toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819967'), 0) AS b, a * a, a * b, b * b;

SELECT 'Constants and columns';
SELECT toDecimal64(1.5, 2) * toDecimal64(2.5, 3), materialize(toDecimal64(1.5, 2)) * toDecimal64(2.5, 3), toDecimal64(1.5, 2) * materialize(toDecimal64(2.5, 3)), materialize(toDecimal64(1.5, 2)) * materialize(toDecimal64(2.5, 3));
SELECT toDecimal128('100000000000000000000.25', 2) * toDecimal32(number - 1, 1) AS c, toDecimal32(number - 1, 1) * toDecimal128('100000000000000000000.25', 2) = c, toTypeName(c) FROM numbers(3);
SELECT toDecimal32(-2.5, 1) * toDecimal128(number, 2) AS c, toDecimal128(number, 2) * toDecimal32(-2.5, 1) = c, toTypeName(c) FROM numbers(3);
SELECT toDecimal256(number, 1) * toDecimal32(number, 1) AS c, toTypeName(c), toDecimal512(number, 1) * toDecimal32(-3, 0) AS d, toTypeName(d) FROM numbers(3);
SELECT toNullable(toDecimal64(1.5, 2)) * toDecimal64(2, 1) AS c, toTypeName(c), CAST(NULL AS Nullable(Decimal(18, 2))) * toDecimal64(2, 1) AS d, toTypeName(d);
SELECT (toDecimal64(1.5, 2), toDecimal32(2, 1)) * toDecimal32(3, 1) AS c, toTypeName(c);
SELECT [toDecimal64(1.5, 2), toDecimal64(-2.25, 2)] * toDecimal32(3, 1) AS c, toTypeName(c);
SELECT sum(toDecimal64(number, 2) * toDecimal64(0.5, 1)) AS c, toTypeName(c) FROM numbers(10);

SELECT 'The scale of the product is too large';
SELECT toDecimal512(1, 100) * toDecimal512(1, 53) AS c, toTypeName(c);
SELECT toDecimal512(1, 100) * toDecimal512(1, 54); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'A decimal with an integer keeps the type of the decimal';
SELECT toTypeName(toDecimal32(1, 2) * 2), toTypeName(2 * toDecimal64(1, 2)), toTypeName(toDecimal128(1, 2) * toInt128(2)), toTypeName(toUInt256(2) * toDecimal256(1, 2)), toTypeName(toDecimal512(1, 2) * toInt8(2));
SELECT toTypeName(CAST(1 AS Decimal(5, 2)) * 2);

SELECT 'A decimal with a floating point number is a floating point number';
SELECT toDecimal64(1.5, 2) * 1.5 AS c, toTypeName(c);

SELECT 'The types as they were before the precision was extended';
SET decimal_multiplication_extends_precision = 0;
SELECT toTypeName(toDecimal32(1, 1) * toDecimal32(1, 2)), toTypeName(toDecimal32(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal128(1, 1) * toDecimal64(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal256(1, 2)), toTypeName(toDecimal256(1, 1) * toDecimal512(1, 2));
SELECT toTypeName(CAST(1 AS Decimal(5, 2)) * CAST(1 AS Decimal(4, 1)));
SELECT toDecimal64(1.5, 2) * toDecimal64(2.5, 3) AS c, toTypeName(c);
SELECT materialize(toDecimal128(1.5, 2)) * toDecimal32(-2.5, 3) AS c, toTypeName(c);
SELECT toDecimal64(-12.647987876, 9) * toDecimal64(123.967645643, 9); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal32(4.2, 8) AS a, a * a; -- { serverError ARGUMENT_OUT_OF_BOUND }
