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
