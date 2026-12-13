-- Comparisons of numbers and decimals of different types and scales, with columns and constants on both sides.

-- { echoOn }

-- Numbers of different types: a column and a constant on every side.
SELECT (toInt8(-1) AS x) < (toUInt64(1) AS y), materialize(x) < y, x < materialize(y), materialize(x) < materialize(y);
SELECT (toUInt64(18446744073709551615) AS x) > (toInt8(-1) AS y), materialize(x) > y, x > materialize(y), materialize(x) > materialize(y);
SELECT (toInt64(-1) AS x) = (toUInt64(18446744073709551615) AS y), materialize(x) = y, x = materialize(y), materialize(x) = materialize(y);
SELECT (toUInt64(9007199254740993) AS x) <= (toFloat64(9007199254740992) AS y), materialize(x) <= y, x <= materialize(y), materialize(x) <= materialize(y);
SELECT (toInt128(-1) AS x) >= (toUInt256(1) AS y), materialize(x) >= y, x >= materialize(y), materialize(x) >= materialize(y);
SELECT (toFloat32(0.5) AS x) != (toInt256(0) AS y), materialize(x) != y, x != materialize(y), materialize(x) != materialize(y);

SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toInt16(number % 7 - 3) AS a, toUInt32(number % 5) AS b FROM numbers(3000));
SELECT sum(a < 2), sum(a <= 2), sum(a = 2), sum(a != 2), sum(a > 2), sum(a >= 2) FROM (SELECT toInt16(number % 7 - 3) AS a FROM numbers(3000));
SELECT sum(2 < b), sum(2 <= b), sum(2 = b), sum(2 != b), sum(2 > b), sum(2 >= b) FROM (SELECT toUInt32(number % 5) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toFloat64(number % 7) / 2 AS a, toUInt8(number % 5) AS b FROM numbers(3000));
SELECT sum(-1 < b), sum(-1 <= b), sum(-1 = b), sum(-1 != b), sum(-1 > b), sum(-1 >= b) FROM (SELECT toUInt64(number % 5) AS b FROM numbers(3000));

-- The types that are compared only with the same type.
SELECT (toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AS x) < (toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba1') AS y), materialize(x) < y, x < materialize(y), materialize(x) < materialize(y);
SELECT (toIPv4('10.0.0.1') AS x) >= (toIPv4('9.255.255.255') AS y), materialize(x) >= y, x >= materialize(y), materialize(x) >= materialize(y);
SELECT (toIPv6('2001:db8::1') AS x) > (toIPv6('2001:db8::2') AS y), materialize(x) > y, x > materialize(y), materialize(x) > materialize(y);
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toIPv6(concat('::', toString(number % 7))) AS a, toIPv6(concat('::', toString(number % 5))) AS b FROM numbers(3000));

-- Decimals of the same type and scale.
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 2) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000));
SELECT sum(a < 2), sum(a <= 2), sum(a = 2), sum(a != 2), sum(a > 2), sum(a >= 2) FROM (SELECT toDecimal64(number % 7, 2) AS a FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(2, 2) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000));

-- Different scales: one of the sides is multiplied.
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 2) AS a, toDecimal64(number % 5, 5) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 5) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 2) AS a, toDecimal64(2.5, 5) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 5) AS a, toDecimal64(2.5, 2) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(2.5, 2) AS a, toDecimal64(number % 5, 5) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(2.5, 5) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000));

-- The same without the overflow check.
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 2) AS a, toDecimal64(number % 5, 5) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 5) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 2) AS a, toDecimal64(2.5, 5) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 5) AS a, toDecimal64(2.5, 2) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(2.5, 2) AS a, toDecimal64(number % 5, 5) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(2.5, 5) AS a, toDecimal64(number % 5, 2) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;

-- With the check, a value that does not fit after the multiplication is compared exactly.
SELECT (toDecimal64(999999999999999, 0) AS x) > (toDecimal64(1.5, 10) AS y), materialize(x) > y, x > materialize(y), materialize(x) > materialize(y);
SELECT (toDecimal64(-999999999999999, 0) AS x) > (toDecimal64(1.5, 10) AS y), materialize(x) > y, x > materialize(y), materialize(x) > materialize(y);
SELECT (toDecimal64(1.5, 10) AS x) <= (toDecimal64(999999999999999, 0) AS y), materialize(x) <= y, x <= materialize(y), materialize(x) <= materialize(y);

-- Decimals of different types, and decimals with integers.
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal32(number % 7, 2) AS a, toDecimal128(number % 5, 2) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal256(number % 7, 20) AS a, toDecimal32(number % 5, 1) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 3) AS a, toInt16(number % 5) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toUInt64(number % 7) AS a, toDecimal64(number % 5, 3) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toInt128(number % 7) AS a, toDecimal32(number % 5, 3) AS b FROM numbers(3000));
SELECT sum(a < 3), sum(a <= 3), sum(a = 3), sum(a != 3), sum(a > 3), sum(a >= 3) FROM (SELECT toDecimal128(number % 7, 3) AS a FROM numbers(3000));
SELECT sum(3 < b), sum(3 <= b), sum(3 = b), sum(3 != b), sum(3 > b), sum(3 >= b) FROM (SELECT toDecimal32(number % 5, 3) AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal32(number % 7, 2) AS a, toDecimal128(number % 5, 4) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDecimal64(number % 7, 3) AS a, toUInt8(number % 5) AS b FROM numbers(3000)) SETTINGS decimal_check_overflow = 0;

-- An unsigned value that does not fit into the type of the comparison.
SELECT toDecimal64(1, 0) < materialize(toUInt64(18446744073709551615)); -- { serverError DECIMAL_OVERFLOW }
SELECT materialize(toDecimal64(1, 0)) < toUInt64(18446744073709551615); -- { serverError DECIMAL_OVERFLOW }

-- `DateTime64` with different scales and with `DateTime`.
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDateTime64(1600000000 + number % 7, 3, 'UTC') AS a, toDateTime64(1600000000 + number % 5, 6, 'UTC') AS b FROM numbers(3000));
SELECT sum(a < b), sum(a <= b), sum(a = b), sum(a != b), sum(a > b), sum(a >= b) FROM (SELECT toDateTime64(1600000000 + number % 7, 3, 'UTC') AS a, toDateTime(1600000000 + number % 5, 'UTC') AS b FROM numbers(3000));
SELECT sum(a < '2020-09-13 12:26:43'), sum(a <= '2020-09-13 12:26:43'), sum(a = '2020-09-13 12:26:43'), sum(a > '2020-09-13 12:26:43') FROM (SELECT toDateTime64(1600000000 + number % 7, 3, 'UTC') AS a FROM numbers(3000));

-- No rows.
SELECT a < b, a < 1, 1 < b FROM (SELECT toDecimal64(number, 2) AS a, toDecimal32(number, 4) AS b FROM numbers(0));
SELECT a < b, a < 1, 1 < b FROM (SELECT toInt8(number) AS a, toUInt64(number) AS b FROM numbers(0));
