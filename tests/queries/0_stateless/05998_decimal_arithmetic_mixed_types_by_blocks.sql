-- Arithmetic on a `Decimal` and an argument of another type: the loops are common for all the types of the arguments,
-- and an argument of another type is converted to the type of the result, by blocks of rows (the rare pairs of types)
-- or inside the loop (the frequent ones). There are more rows here than a block has.

SET decimal_check_overflow = 1;
SET max_threads = 1;

SELECT 'columns of rare types';
SELECT sum(toDecimal256(number, 2) + toDecimal32(number % 100, 1)), sum(toDecimal32(number % 100, 1) - toDecimal256(number, 2)) FROM numbers(5000);
SELECT sum(toInt128(number) * toDecimal64(number % 1000, 1)), sum(toDecimal64(number % 1000, 1) * toUInt256(number)) FROM numbers(5000);
SELECT sum(toDecimal128(number, 3) / toInt256(number % 7 + 1)), sum(intDiv(toDecimal256(number, 3), toDecimal64(number % 7 + 1, 2))) FROM numbers(5000);
SELECT sum(least(toDecimal256(number, 1), toInt128(5000 - number))), sum(greatest(toUInt128(number), toDecimal32(5000 - number, 2))) FROM numbers(5000);
SELECT sum(toDecimal32(number % 1000, 2) * toUInt128(number % 13)), sum(toInt256(number % 13) + toDecimal32(number, 3)) FROM numbers(5000);

SELECT 'columns of frequent types';
SELECT sum(toDecimal64(number, 2) + toDecimal32(number % 100, 1)), sum(toDecimal32(number % 100, 1) - toDecimal64(number, 2)) FROM numbers(5000);
SELECT sum(toDecimal64(number, 2) * toUInt8(number % 200)), sum(toInt16(number % 300 - 150) * toDecimal128(number, 4)) FROM numbers(5000);
SELECT sum(toDecimal128(number, 3) / toInt32(number % 7 + 1)), sum(intDiv(toDecimal64(number, 3), toDecimal32(number % 7 + 1, 2))) FROM numbers(5000);
SELECT sum(toDecimal32(number % 1000, 2) * toUInt64(number % 13)), sum(toInt64(number % 13) + toDecimal32(number, 3)) FROM numbers(5000);

SELECT 'constants';
SELECT sum(toDecimal256(number, 2) + toDecimal32(7.5, 1)), sum(toInt128(3) * toDecimal64(number, 1)), sum(toDecimal32(number, 2) / toUInt256(3)) FROM numbers(5000);
SELECT sum(toDecimal64(number, 2) + toDecimal32(7.5, 1)), sum(3 * toDecimal64(number, 1)), sum(toDecimal32(number, 2) / 3) FROM numbers(5000);
SELECT toDecimal32(1.5, 1) * toInt128(3), toUInt256(10) - toDecimal64(2.5, 1), toDecimal128(10, 2) / toInt256(4), intDiv(toDecimal256(10, 2), toDecimal32(4, 1));

SELECT 'without the check of overflow';
SELECT sum(toDecimal256(number, 2) + toDecimal32(number % 100, 1)), sum(toInt128(number) * toDecimal64(number % 1000, 1)), sum(toDecimal64(number, 2) * toUInt8(number % 200))
FROM numbers(5000) SETTINGS decimal_check_overflow = 0;

SELECT 'an operand does not fit into the type of the result';
SELECT sum(toDecimal32(1, 0) * toUInt128(number * 1000000)) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(toDecimal32(1, 0) * toUInt64(number * 1000000)) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(toInt256(number * 1000000) + toDecimal32(1, 0)) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(toDecimal32(1, 0) * toUInt128(10000000000)) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(toDecimal32(1, 0) * toUInt128(number * 1000)) FROM numbers(5000);
SELECT sum(toDecimal32(1, 0) * toUInt64(number * 1000)) FROM numbers(5000);

SELECT 'the error of the first row that fails is reported';
SELECT sum(intDiv(toDecimal32(1, 0), toInt128(multiIf(number = 100, 0, number = 3000, 10000000000, 1)))) FROM numbers(5000); -- { serverError ILLEGAL_DIVISION }
SELECT sum(intDiv(toDecimal32(1, 0), toInt128(multiIf(number = 100, 10000000000, number = 3000, 0, 1)))) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(intDiv(toDecimal32(1, 0), toInt128(multiIf(number = 100, 0, number = 200, 10000000000, 1)))) FROM numbers(5000); -- { serverError ILLEGAL_DIVISION }
SELECT sum(intDiv(toDecimal32(1, 0), toInt128(multiIf(number = 100, 10000000000, number = 200, 0, 1)))) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(intDiv(toDecimal32(1, 0), toInt64(multiIf(number = 100, 0, number = 3000, 10000000000, 1)))) FROM numbers(5000); -- { serverError ILLEGAL_DIVISION }
SELECT sum(intDiv(toDecimal32(1, 0), toInt64(multiIf(number = 100, 10000000000, number = 3000, 0, 1)))) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }
SELECT sum(toDecimal64(number, 0) * toInt128(multiIf(number = 4000, 1000000000000000000, number = 4500, 100000000000000000000, 1))) FROM numbers(5000); -- { serverError DECIMAL_OVERFLOW }

SELECT 'a divisor that is NULL';
SELECT count(), count(r), sum(r) FROM (SELECT intDiv(toDecimal64(number, 2), if(number % 3 = 0, NULL, toInt128(number % 7 + 1))) AS r FROM numbers(5000));
SELECT count(), count(r), sum(r) FROM (SELECT intDiv(toInt128(number), if(number % 3 = 0, NULL, toDecimal32(number % 7 + 1, 1))) AS r FROM numbers(5000));
SELECT count(), count(r), sum(r) FROM (SELECT toDecimal256(number, 2) / if(number % 3 = 0, NULL, toDecimal32(number % 7 + 1, 1)) AS r FROM numbers(5000));
SELECT count(), count(r), sum(r) FROM (SELECT intDiv(toDecimal64(number, 2), if(number % 3 = 0, NULL, toInt32(number % 7 + 1))) AS r FROM numbers(5000));
SELECT count(), count(r) FROM (SELECT intDiv(toInt128(10000000000) + number, materialize(CAST(NULL AS Nullable(Decimal32(0))))) AS r FROM numbers(5000));
SELECT count(), count(r) FROM (SELECT intDiv(toInt128(10000000000), materialize(CAST(NULL AS Nullable(Decimal32(0))))) AS r FROM numbers(5000));
SELECT count(), count(r) FROM (SELECT intDiv(toInt128(10000000000) + number, CAST(NULL AS Nullable(Decimal32(0)))) AS r FROM numbers(5000));
SELECT count(r) FROM (SELECT intDiv(toInt128(10000000000) + number, if(number % 2 = 0, NULL, toDecimal32(1, 0))) AS r FROM numbers(5000)); -- { serverError DECIMAL_OVERFLOW }
