-- `Decimal512`: the decimal type for precisions from 77 to 153.

-- The names of the columns in the `Vertical` format are not cut, so that the output is easy to read.
SET output_format_pretty_max_column_name_width_cut_to = 0;

SELECT '-- types';
SELECT
    toTypeName(CAST('1' AS Decimal512(10))),
    toTypeName(CAST('1' AS Decimal(77, 5))),
    toTypeName(CAST('0.1' AS Decimal(153, 153))),
    toTypeName(toDecimal512('1', 2)),
    toTypeName(CAST('1' AS Decimal(76, 5)))
FORMAT Vertical;
SELECT CAST('1' AS Decimal(154, 0)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT CAST('1' AS Decimal512(154)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toDecimal512('1', 154); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- limits';
SELECT toDecimal512(repeat('9', 153), 0) AS max, toDecimal512(concat('-', repeat('9', 153)), 0) AS min FORMAT Vertical;
SELECT toDecimal512(concat('0.', repeat('9', 153)), 153) AS max, toDecimal512(concat('-0.', repeat('1', 153)), 153) AS negative FORMAT Vertical;
SELECT toDecimal512(concat('1', repeat('0', 153)), 0); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT toDecimal512(concat('1.', repeat('0', 153)), 153); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- text';
-- Scales on both sides of what a 256-bit decimal holds.
SELECT toString(CAST('1234567890.5' AS Decimal(153, 1)));
SELECT toString(CAST(concat('-12345.', repeat('6', 76)) AS Decimal(153, 76))) = concat('-12345.', repeat('6', 76));
SELECT toString(CAST(concat('-12345.', repeat('6', 77)) AS Decimal(153, 77))) = concat('-12345.', repeat('6', 77));
SELECT toString(CAST(concat('12345.', repeat('6', 78)) AS Decimal(153, 78))) = concat('12345.', repeat('6', 78));
SELECT toString(CAST(concat('9.', repeat('0', 151), '1') AS Decimal(153, 152))) = concat('9.', repeat('0', 151), '1');
SELECT toString(CAST(concat('0.', repeat('0', 152), '1') AS Decimal(153, 153))) = concat('0.', repeat('0', 152), '1');
SELECT CAST('1.50' AS Decimal(153, 100)), CAST('-0.000' AS Decimal(153, 100)), CAST('1e2' AS Decimal(153, 100)), CAST('-1.5e-3' AS Decimal(153, 100));
SELECT CAST(1.5 AS Decimal512(100)), CAST(123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890.5 AS Decimal512(1));
SELECT toDecimalString(CAST('1.5' AS Decimal(153, 100)), 120) = concat('1.5', repeat('0', 119)), toDecimalString(CAST('1.25' AS Decimal(153, 100)), 1);

SELECT '-- arithmetic';
WITH
    toDecimal512('12345678901234567890123456789012345678901234567890.12345678901234567890', 20) AS a,
    toDecimal512('-0.00000000000000000003', 20) AS b
SELECT a + b AS plus, a - b AS minus, a * b AS multiply, a / b AS divide, -a AS negate, abs(b) AS abs,
       toTypeName(a + b) AS plus_type, toTypeName(a * b) AS multiply_type, toTypeName(a / b) AS divide_type
FORMAT Vertical;

SELECT
    toDecimal512('1.5', 1) + toDecimal32('2.25', 2) AS a, toTypeName(a),
    toDecimal64('1.5', 1) * toDecimal512('2', 100) AS b, toTypeName(b),
    toDecimal512('7', 0) + 1 AS c, toTypeName(c),
    toDecimal256('7.5', 1) - toDecimal512('0.25', 2) AS d, toTypeName(d),
    toDecimal512('10', 0) / 4 AS e, toTypeName(e)
FORMAT Vertical;
-- A value that does not fit into the narrower decimals, with an argument of another type on either side.
WITH CAST('12345678901234567890123456789012345678901234567890123456789012345678901234567890.12345678901234567890' AS Decimal(153, 20)) AS a
SELECT
    a + toDecimal32('1.5', 4) AS plus_decimal32,
    toDecimal64('-0.00000001', 8) + a AS decimal64_plus,
    a - toDecimal128('1', 30) AS minus_decimal128,
    toDecimal256('0.5', 40) - a AS decimal256_minus,
    a * toDecimal256('2', 0) AS multiply_decimal256,
    toDecimal32('-0.001', 3) * a AS decimal32_multiply,
    a / toInt8(-2) AS divide_int8,
    toUInt64(3) * a AS uint64_multiply,
    a - toInt256('1000000000000000000000000000000000000000000000000000000000000') AS minus_int256,
    a / toDecimal64('0.5', 1) AS divide_decimal64,
    intDiv(a, toDecimal128('1000000000000000000000000000000', 0)) AS int_div_decimal128,
    least(a, toDecimal256('1', 30)) AS least_decimal256,
    toTypeName(least(a, toDecimal256('1', 30))) AS least_type,
    toTypeName(toDecimal32('-0.001', 3) * a) AS multiply_type
FORMAT Vertical;
SELECT materialize(toDecimal512('1.5', 10)) + materialize(toDecimal32('2.25', 2)), toDecimal64('2', 3) * materialize(toDecimal512('1.5', 10)), materialize(toDecimal512('7.5', 1)) - toUInt8(2), toInt128(3) * materialize(toDecimal512('1.5', 1));
SELECT toDecimal512('1', 0) / toDecimal512('0', 0); -- { serverError ILLEGAL_DIVISION }
-- The result of a narrower decimal with a 512-bit integer is of the type of the decimal, as with the other integers.
SELECT toDecimal64('1.5', 2) * toInt512(2) AS a, toTypeName(a), toUInt512(3) + toDecimal256('0.5', 10) AS b, toTypeName(b), materialize(toDecimal32('7.5', 1)) / materialize(toInt512(-3)) AS c, toTypeName(c);
-- An integer that does not fit into the decimal is an overflow, as with the integers of the other widths.
SELECT toDecimal32('1', 0) + bitShiftLeft(toInt512(1), 300); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal32('1', 0) + toInt256('10000000000'); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal32('1', 0) + bitShiftLeft(toInt512(1), 300) SETTINGS decimal_check_overflow = 0;
-- A row where the divisor is NULL is not calculated, so the integer in it does not have to fit, as with the 256-bit integers.
SELECT bitShiftLeft(toInt512(1), 300) / CAST(NULL AS Nullable(Decimal(76, 0))), materialize(bitShiftLeft(toInt512(1), 300)) / materialize(CAST(NULL AS Nullable(Decimal(76, 0)))),
    bitShiftLeft(toInt512(1), 300) / materialize(CAST(NULL AS Nullable(Decimal(76, 0)))), materialize(bitShiftLeft(toUInt512(1), 300)) % CAST(NULL AS Nullable(Decimal(9, 2))),
    positiveModulo(materialize(bitShiftLeft(toInt512(1), 300)), materialize(CAST(NULL AS Nullable(Decimal(18, 2))))),
    intDiv(materialize(bitShiftLeft(toInt512(1), 300)), materialize(CAST(NULL AS Nullable(Decimal(38, 0)))));
SELECT number, if(number % 2 = 0, bitShiftLeft(toInt512(1), 300), toInt512(7)) / if(number % 2 = 0, NULL, toDecimal32(2, 0)) FROM numbers(4) ORDER BY number;
SELECT number, if(number % 2 = 0, bitShiftLeft(toInt512(1), 300), toInt512(7)) / if(number % 2 = 1, NULL, toDecimal32(2, 0)) FROM numbers(4) ORDER BY number; -- { serverError DECIMAL_OVERFLOW }
-- A 512-bit integer is compared with a decimal exactly, whatever the values are: an integer above the maximum of `Int512`,
-- an integer that does not fit into the decimal, a decimal of a large scale. It does not depend on the check of overflows.
SELECT
    bitShiftLeft(toUInt512(1), 511) > toDecimal32('0', 0),
    bitNot(toUInt512(0)) > toDecimal512('1.5', 100),
    toDecimal64('1.5', 10) < bitNot(toUInt512(0)),
    bitNot(toUInt512(0)) = toDecimal256('1', 70),
    -bitShiftLeft(toInt512(1), 510) < toDecimal512('-1.5', 150),
    bitShiftLeft(toInt512(1), 510) >= toDecimal128('1', 30),
    materialize(bitShiftLeft(toUInt512(1), 511)) != materialize(toDecimal32('0', 0)),
    toInt512(999) = toDecimal512('999', 150),
    toInt512(1000) > toDecimal512('999.5', 150),
    toUInt512(2) > toDecimal512('1.5', 150),
    materialize(toInt512(-1000)) < materialize(toDecimal512('-999.5', 150))
SETTINGS decimal_check_overflow = 1;
SELECT
    bitShiftLeft(toUInt512(1), 511) > toDecimal32('0', 0),
    bitNot(toUInt512(0)) > toDecimal512('1.5', 100),
    toDecimal64('1.5', 10) < bitNot(toUInt512(0)),
    bitNot(toUInt512(0)) = toDecimal256('1', 70),
    -bitShiftLeft(toInt512(1), 510) < toDecimal512('-1.5', 150),
    bitShiftLeft(toInt512(1), 510) >= toDecimal128('1', 30),
    materialize(bitShiftLeft(toUInt512(1), 511)) != materialize(toDecimal32('0', 0)),
    toInt512(999) = toDecimal512('999', 150),
    toInt512(1000) > toDecimal512('999.5', 150),
    toUInt512(2) > toDecimal512('1.5', 150),
    materialize(toInt512(-1000)) < materialize(toDecimal512('-999.5', 150))
SETTINGS decimal_check_overflow = 0;
-- A decimal can hold a value of more digits than its precision, up to the whole 512 bits. The comparison is exact for it as well.
WITH toDecimal512(1, 153) AS one, toDecimal512(6, 153) AS six
SELECT toInt512(2) > one, toInt512(2) = one, toInt512(1) = one, toUInt512(1) = one, toInt512(0) < one, toInt512(6) = six, toInt512(7) > six, toUInt512(5) < six,
    materialize(toInt512(6)) >= materialize(six), materialize(six) != materialize(toUInt512(6)), toInt512(-1) < -six;
-- And so it is for a narrower integer: it is not brought to the scale of the decimal, where it would not fit.
WITH toDecimal512(6, 153) AS six
SELECT toInt8(7) > six, toUInt64(6) = six, materialize(toInt16(5)) < materialize(six), materialize(six) <= materialize(toUInt256(6)), toInt128(-7) < -six,
    materialize(-six) > materialize(toInt32(-6)), six != toUInt8(6);
SELECT number, toDecimal512(number, 153) > toUInt8(3), toDecimal512(number, 153) = materialize(toInt64(4)), 5 <= toDecimal512(number, 153) FROM numbers(3, 3) ORDER BY number;
SELECT count() FROM numbers(7) WHERE toDecimal512(number, 153) >= 4;
-- A narrower decimal is compared with a 512-bit integer in 512 bits, so the integer does not have to fit into the type of the decimal.
SELECT toDecimal256('1.5', 10) < toInt512(2), toUInt512(2) > toDecimal32('1.5', 2), toDecimal64('2', 3) = toUInt512(2), materialize(toInt512(-2)) < materialize(toDecimal128('-1.5', 20)),
    toDecimal32('1.5', 2) < bitShiftLeft(toInt512(1), 400), -bitShiftLeft(toInt512(1), 400) < toDecimal256('-1.5', 70), bitShiftLeft(toUInt512(1), 300) > materialize(toDecimal64('1.5', 2));
SELECT intDiv(toDecimal512('7.9', 1), 2), toDecimal512('7.5', 1) % toDecimal512('2', 0), sign(toDecimal512('-0.1', 100)), sign(toDecimal512('0', 100));
SELECT materialize(toDecimal512('1.5', 100)) * number, materialize(toDecimal512('1.5', 100)) + materialize(toDecimal512('0.5', 50)) FROM numbers(3);

SELECT '-- comparisons';
SELECT
    toDecimal512('1.10', 2) = toDecimal512('1.1', 100),
    toDecimal512('1.1', 50) < toDecimal32('1.2', 1),
    toDecimal512('-1', 0) < 0,
    toDecimal512('1.5', 1) > 1.4,
    toDecimal512('1', 0) = toInt512(1),
    toDecimal512('2', 100) != toDecimal256('2', 5),
    least(toDecimal512('1', 100), toDecimal512('2', 100)),
    greatest(toDecimal512('1', 100), toDecimal512('2', 100));
SELECT if(number % 2 = 0, toDecimal512('1.5', 100), toDecimal512('2.5', 100)) AS x, multiIf(number = 0, toDecimal512('1', 5), number = 1, toDecimal512('2', 5), toDecimal512('3', 5)) AS y, toTypeName(x), toTypeName(y) FROM numbers(3);

SELECT '-- common types';
SELECT
    toTypeName([toDecimal512('1', 100), toDecimal32('1', 2)]),
    toTypeName([toDecimal256('1', 10), toDecimal512('1', 5)]),
    toTypeName([toDecimal512('1', 100), toInt64(1)]),
    toTypeName(if(1, toDecimal512('1', 100), toUInt8(1)))
FORMAT Vertical;

SELECT '-- conversions';
SELECT toDecimal512(42, 3), toDecimal512(-42.5, 1), toDecimal512(toInt512('-123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890'), 2);
SELECT toDecimal512(toDecimal256('1.23', 2), 5), toDecimal256(toDecimal512('1.23', 100), 2), toDecimal32(toDecimal512('1.23', 100), 1), toInt512(toDecimal512('123.99', 2)), toUInt8(toDecimal512('12.5', 100));
SELECT toFloat64(toDecimal512('0.5', 150)), toFloat64(toDecimal512(concat('1', repeat('0', 100)), 0)), toString(toDecimal512('-0.5', 150));
SELECT toDecimal512(bitShiftLeft(toUInt512(1), 400), 0) = toDecimal512(toString(bitShiftLeft(toUInt512(1), 400)), 0), toUInt512(toDecimal512(bitShiftLeft(toUInt512(1), 400), 0)) = bitShiftLeft(toUInt512(1), 400);
SELECT toDecimal256(toDecimal512(repeat('9', 100), 0), 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512(bitNot(toUInt512(0)), 0); -- { serverError DECIMAL_OVERFLOW }
SELECT toDecimal512OrZero('x', 2), toDecimal512OrNull('x', 2), toDecimal512OrDefault('x', 2, toDecimal512('-1', 2)), toDecimal512OrZero('1.5', 100), toDecimal512OrNull('1.5', 100);
SELECT accurateCastOrNull(toDecimal512(repeat('9', 100), 0), 'Decimal(76, 0)'), accurateCast(toDecimal512('5', 100), 'Int8'), CAST(toDecimal512('1.5', 100) AS String);

SELECT '-- multiplyDecimal and divideDecimal';
SELECT multiplyDecimal(toDecimal512('1.5', 1), toDecimal512('2.5', 1)) AS a, toTypeName(a), multiplyDecimal(toDecimal512('1.5', 100), toDecimal32('2', 0), 120) AS b, toTypeName(b) FORMAT Vertical;
SELECT divideDecimal(toDecimal512('1', 0), toDecimal512('3', 0), 150) AS a, toTypeName(a), divideDecimal(toDecimal64('1', 0), toDecimal512('7', 0), 100) AS b, toTypeName(b) FORMAT Vertical;
SELECT multiplyDecimal(materialize(toDecimal512('1.5', 80)), materialize(toDecimal256('2', 0)), 90), divideDecimal(materialize(toDecimal512('3', 0)), toDecimal512('2', 0), 80) FROM numbers(2);
SELECT multiplyDecimal(toDecimal512('1', 0), toDecimal512('1', 0), 154); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT divideDecimal(toDecimal512('1', 0), toDecimal512('0', 0)); -- { serverError ILLEGAL_DIVISION }

-- Operands of the maximum number of digits: the long division does not overflow.
SELECT divideDecimal(toDecimal512(repeat('8', 153), 0), toDecimal512(repeat('9', 153), 0), 1), divideDecimal(toDecimal512(repeat('9', 153), 0), toDecimal512(repeat('3', 153), 0), 0),
    divideDecimal(toDecimal256(repeat('8', 76), 0), toDecimal256(repeat('9', 76), 0), 1), divideDecimal(toDecimal256(repeat('9', 76), 0), toDecimal256(repeat('3', 76), 0), 0);
-- The minimum of the backing integer: its absolute value does not fit into the signed integer.
WITH toDecimal512(bitShiftLeft(toInt512(1), 511), 0) AS x, toDecimal256(bitShiftLeft(toInt256(1), 255), 0) AS y
SELECT toString(divideDecimal(x, toDecimal512(10, 0))) = toString(intDiv(toInt512(x), toInt512(10))), toString(multiplyDecimal(x, toDecimal512('0.1', 1), 0)) = toString(intDiv(toInt512(x), toInt512(10))),
    divideDecimal(x, x), divideDecimal(x, toDecimal512(-20, 0)) = toDecimal512(intDiv(bitShiftLeft(toInt512(1), 510), 10), 0),
    toString(divideDecimal(y, toDecimal256(10, 0))) = toString(intDiv(toInt256(y), toInt256(10))), toString(multiplyDecimal(y, toDecimal256('0.1', 1), 0)) = toString(intDiv(toInt256(y), toInt256(10))),
    divideDecimal(y, y), divideDecimal(toDecimal256(10, 0), y, 76);
WITH toDecimal512(bitShiftLeft(toInt512(1), 511), 0) AS x SELECT divideDecimal(x, toDecimal512(1, 0)); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- rounding';
WITH toDecimal512('12345.678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567895', 100) AS x
SELECT round(x, 3), floor(x, 3), ceil(x, 3), trunc(x, 3), round(x, 99), round(x, -2), roundBankers(toDecimal512('2.5', 100), 0), toTypeName(round(x, 3)) FORMAT Vertical;

SELECT '-- other functions';
SELECT sqrt(toDecimal512('4', 100)), exp(toDecimal512('0', 100)), toTypeName(sqrt(toDecimal512('4', 100)));
SELECT [toDecimal512('1.5', 100), toDecimal512('2.5', 100)] AS a, toTypeName(a), arraySum(a) AS s, toTypeName(s), arrayAvg(a), arrayMax(a), arrayCumSum(a), arrayDifference(a), has(a, toDecimal512('2.5', 100)), indexOf(a, toDecimal256('2.5', 1));
SELECT arraySort([toDecimal512('3', 100), toDecimal512('-3', 100), toDecimal512('0', 100)]), arrayCompact([toDecimal512('1', 100), toDecimal512('1', 100)]), arrayDistinct([toDecimal512('1', 100), toDecimal512('1', 100)]);
SELECT hex(toDecimal512('1', 0)) = concat('01', repeat('0', 126)), sipHash64(toDecimal512('1', 100)) != sipHash64(toDecimal512('2', 100)), toTypeName(reinterpret(toInt512(15), 'Decimal(153, 1)')), reinterpret(toInt512(15), 'Decimal(153, 1)');
SELECT isNull(CAST(NULL AS Nullable(Decimal(153, 100)))), ifNull(CAST(NULL AS Nullable(Decimal(153, 100))), toDecimal512('1', 100)), assumeNotNull(toNullable(toDecimal512('1', 100)));
