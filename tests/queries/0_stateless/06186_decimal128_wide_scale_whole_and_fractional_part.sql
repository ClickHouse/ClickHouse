-- The whole and the fractional part of a `Decimal128` with a scale from 20 to 38: the multiplier of such a scale
-- takes more than 64 bits, and the division by it is done in two steps. Values of every magnitude and both signs;
-- the scales below 20 are here for comparison.

SELECT 1, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 1)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(1)') AS d FROM numbers(100000));
SELECT 18, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 18)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(18)') AS d FROM numbers(100000));
SELECT 19, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 19)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(19)') AS d FROM numbers(100000));
SELECT 20, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 20)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(20)') AS d FROM numbers(100000));
SELECT 21, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 21)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(21)') AS d FROM numbers(100000));
SELECT 25, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 25)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(25)') AS d FROM numbers(100000));
SELECT 30, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 30)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(30)') AS d FROM numbers(100000));
SELECT 37, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 37)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(37)') AS d FROM numbers(100000));
SELECT 38, count(), sum(cityHash64(toString(d))), sum(cityHash64(toString(-d))), sum(cityHash64(toInt128(d))), sum(cityHash64(toInt128(-d))),
    sum(cityHash64(toDecimalString(d, 3))), sum(cityHash64(toDecimalString(-d, 38)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(38)') AS d FROM numbers(100000));

SELECT 20, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(20)') AS d FROM numbers(100000));
SELECT 21, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(21)') AS d FROM numbers(100000));
SELECT 25, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(25)') AS d FROM numbers(100000));
SELECT 30, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(30)') AS d FROM numbers(100000));
SELECT 37, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(37)') AS d FROM numbers(100000));
SELECT 38, sum(cityHash64(toInt64(d))), sum(cityHash64(toInt64(-d)))
FROM (SELECT reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(38)') AS d FROM numbers(100000));

-- Values around the multiplier, where the whole part becomes non-zero.
SELECT d, -d, toInt128(d), toInt128(-d), toInt64(d), toInt64(-d), toDecimalString(d, 5), toDecimalString(-d, 20)
FROM (SELECT arrayJoin([
    toDecimal128('0', 20),
    toDecimal128('0.00000000000000000001', 20),
    toDecimal128('0.5', 20),
    toDecimal128('0.99999999999999999999', 20),
    toDecimal128('1', 20),
    toDecimal128('1.00000000000000000001', 20),
    toDecimal128('9.99999999999999999999', 20),
    toDecimal128('10', 20),
    toDecimal128('12345678901234567.12345678901234567891', 20),
    toDecimal128('999999999999999999.99999999999999999999', 20)]) AS d);

SELECT d, -d, toInt128(d), toInt128(-d), toInt64(d), toInt64(-d), toDecimalString(d, 5), toDecimalString(-d, 30)
FROM (SELECT arrayJoin([
    toDecimal128('0.999999999999999999999999999999', 30),
    toDecimal128('1', 30),
    toDecimal128('12345678.123456789012345678901234567891', 30),
    toDecimal128('99999999.999999999999999999999999999999', 30)]) AS d);

SELECT d, -d, toInt128(d), toInt128(-d), toInt64(d), toInt64(-d), toDecimalString(d, 5), toDecimalString(-d, 38)
FROM (SELECT arrayJoin([
    toDecimal128('0.00000000000000000000000000000000000001', 38),
    toDecimal128('0.99999999999999999999999999999999999999', 38)]) AS d);

SELECT d, -d, toInt128(d), toInt128(-d), toInt64(d), toInt64(-d), toDecimalString(d, 5), toDecimalString(-d, 37)
FROM (SELECT arrayJoin([
    toDecimal128('1.5', 37),
    toDecimal128('9.9999999999999999999999999999999999999', 37)]) AS d);

-- All the integer types against a division in 256 bits: the number of mismatches for each type. The types that do not hold
-- every whole part get zero in place of the values out of their range; the last column checks that enough values are left.
SELECT 20, count(), countIf(toInt64(d) != w), countIf(toInt128(d) != w), countIf(toInt256(d) != w), countIf(toInt512(d) != w),
    countIf(toInt8(if(i8, d, z)) != if(i8, w, 0)), countIf(toInt16(if(i16, d, z)) != if(i16, w, 0)), countIf(toInt32(if(i32, d, z)) != if(i32, w, 0)),
    countIf(toUInt8(if(u8, d, z)) != if(u8, w, 0)), countIf(toUInt16(if(u16, d, z)) != if(u16, w, 0)), countIf(toUInt32(if(u32, d, z)) != if(u32, w, 0)),
    countIf(toUInt64(if(u, d, z)) != if(u, w, 0)), countIf(toUInt128(if(u, d, z)) != if(u, w, 0)),
    countIf(toUInt256(if(u, d, z)) != if(u, w, 0)), countIf(toUInt512(if(u, d, z)) != if(u, w, 0)),
    least(countIf(i8), countIf(i16), countIf(i32), countIf(u8), countIf(u16), countIf(u32), countIf(u)) > 50000
FROM (SELECT if(number % 2, x, -x) AS d, toDecimal128(0, 20) AS z, intDiv(toInt256(reinterpret(d, 'Int128')), toInt256('1' || repeat('0', 20))) AS w,
    w BETWEEN -128 AND 127 AS i8, w BETWEEN -32768 AND 32767 AS i16, w BETWEEN -2147483648 AND 2147483647 AS i32,
    w BETWEEN 0 AND 255 AS u8, w BETWEEN 0 AND 65535 AS u16, w BETWEEN 0 AND 4294967295 AS u32, w >= 0 AS u
    FROM (SELECT number, reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(20)') AS x FROM numbers(100000)));
SELECT 29, count(), countIf(toInt64(d) != w), countIf(toInt128(d) != w), countIf(toInt256(d) != w), countIf(toInt512(d) != w),
    countIf(toInt8(if(i8, d, z)) != if(i8, w, 0)), countIf(toInt16(if(i16, d, z)) != if(i16, w, 0)), countIf(toInt32(if(i32, d, z)) != if(i32, w, 0)),
    countIf(toUInt8(if(u8, d, z)) != if(u8, w, 0)), countIf(toUInt16(if(u16, d, z)) != if(u16, w, 0)), countIf(toUInt32(if(u32, d, z)) != if(u32, w, 0)),
    countIf(toUInt64(if(u, d, z)) != if(u, w, 0)), countIf(toUInt128(if(u, d, z)) != if(u, w, 0)),
    countIf(toUInt256(if(u, d, z)) != if(u, w, 0)), countIf(toUInt512(if(u, d, z)) != if(u, w, 0)),
    least(countIf(i8), countIf(i16), countIf(i32), countIf(u8), countIf(u16), countIf(u32), countIf(u)) > 50000
FROM (SELECT if(number % 2, x, -x) AS d, toDecimal128(0, 29) AS z, intDiv(toInt256(reinterpret(d, 'Int128')), toInt256('1' || repeat('0', 29))) AS w,
    w BETWEEN -128 AND 127 AS i8, w BETWEEN -32768 AND 32767 AS i16, w BETWEEN -2147483648 AND 2147483647 AS i32,
    w BETWEEN 0 AND 255 AS u8, w BETWEEN 0 AND 65535 AS u16, w BETWEEN 0 AND 4294967295 AS u32, w >= 0 AS u
    FROM (SELECT number, reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(29)') AS x FROM numbers(100000)));
SELECT 38, count(), countIf(toInt64(d) != w), countIf(toInt128(d) != w), countIf(toInt256(d) != w), countIf(toInt512(d) != w),
    countIf(toInt8(if(i8, d, z)) != if(i8, w, 0)), countIf(toInt16(if(i16, d, z)) != if(i16, w, 0)), countIf(toInt32(if(i32, d, z)) != if(i32, w, 0)),
    countIf(toUInt8(if(u8, d, z)) != if(u8, w, 0)), countIf(toUInt16(if(u16, d, z)) != if(u16, w, 0)), countIf(toUInt32(if(u32, d, z)) != if(u32, w, 0)),
    countIf(toUInt64(if(u, d, z)) != if(u, w, 0)), countIf(toUInt128(if(u, d, z)) != if(u, w, 0)),
    countIf(toUInt256(if(u, d, z)) != if(u, w, 0)), countIf(toUInt512(if(u, d, z)) != if(u, w, 0)),
    least(countIf(i8), countIf(i16), countIf(i32), countIf(u8), countIf(u16), countIf(u32), countIf(u)) > 50000
FROM (SELECT if(number % 2, x, -x) AS d, toDecimal128(0, 38) AS z, intDiv(toInt256(reinterpret(d, 'Int128')), toInt256('1' || repeat('0', 38))) AS w,
    w BETWEEN -128 AND 127 AS i8, w BETWEEN -32768 AND 32767 AS i16, w BETWEEN -2147483648 AND 2147483647 AS i32,
    w BETWEEN 0 AND 255 AS u8, w BETWEEN 0 AND 65535 AS u16, w BETWEEN 0 AND 4294967295 AS u32, w >= 0 AS u
    FROM (SELECT number, reinterpret(bitShiftRight(reinterpretAsUInt128(sipHash128(number)), number % 127 + 1), 'Decimal128(38)') AS x FROM numbers(100000)));

-- The smallest and the largest `Int128` under the decimal.
SELECT toInt64(materialize(reinterpret(toInt128('-170141183460469231731687303715884105728'), 'Decimal128(20)'))),
    toInt256(materialize(reinterpret(toInt128('170141183460469231731687303715884105727'), 'Decimal128(20)'))),
    toInt64(materialize(reinterpret(toInt128('-170141183460469231731687303715884105728'), 'Decimal128(38)')));

-- The limits of the destination types.
SELECT d, toInt8(d) FROM (SELECT arrayJoin([toDecimal128('127.99', 20), toDecimal128('-128.99', 20)]) AS d);
SELECT toInt8(materialize(toDecimal128('128', 20))); -- { serverError DECIMAL_OVERFLOW }
SELECT toUInt64(materialize(toDecimal128('-0.99', 20))), toUInt256(materialize(toDecimal128('-0.99', 20)));
SELECT toUInt64(materialize(toDecimal128('-1', 20))); -- { serverError DECIMAL_OVERFLOW }
SELECT toUInt256(materialize(toDecimal128('-1', 20))); -- { serverError DECIMAL_OVERFLOW }

-- A value out of range is an error, except under a NULL. `nullIf` keeps the value under the NULL.
SELECT CAST(nullIf(toDecimal128(number * 1000 + 5, 20), 1005) AS Nullable(Int8)) FROM numbers(2);
SELECT CAST(toNullable(toDecimal128(number * 1000, 20)) AS Nullable(Int8)) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }
SELECT CAST(nullIf(toDecimal128(number * 1000, 20), 0) AS Nullable(Int8)) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }
