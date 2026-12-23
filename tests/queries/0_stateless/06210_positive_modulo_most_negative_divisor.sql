-- positiveModulo and positiveModuloOrNull by the most negative value of a signed divisor type return a % |b| instead of throwing.
-- https://github.com/ClickHouse/ClickHouse/issues/142415

SELECT positiveModulo(toInt8(-1), toInt8(-128)) AS r, toTypeName(r);
SELECT positiveModuloOrNull(toInt8(-1), toInt8(-128)) AS r, toTypeName(r);
SELECT pmod(toInt8(-1), materialize(toInt8(-128))), tuplePositiveModuloByNumber((toInt8(-1), toInt8(-2)), toInt8(-128));

SELECT
    positiveModulo(materialize(toInt8(-1)), toInt8(-128)),
    positiveModulo(materialize(toInt16(-1)), toInt16(-32768)),
    positiveModulo(materialize(toInt32(-1)), toInt32(-2147483648)),
    positiveModulo(materialize(toInt64(-1)), toInt64(-9223372036854775808)),
    positiveModulo(materialize(toInt128(-1)), CAST('-170141183460469231731687303715884105728', 'Int128')),
    positiveModulo(materialize(toInt256(-1)), CAST('-57896044618658097711785492504343953926634992332820282019728792003956564819968', 'Int256'));
SELECT positiveModulo(materialize(CAST(-1, 'Int512')), CAST('-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048', 'Int512'));

SELECT
    positiveModulo(toInt64(-1), toInt8(-128)),
    positiveModulo(toInt8(-1), toInt64(-9223372036854775808)),
    positiveModulo(toInt8(-128), toInt16(-32768)),
    positiveModulo(toInt16(-129), toInt8(-128)),
    positiveModulo(toInt16(-256), toInt8(-128)),
    positiveModulo(toInt8(-128), toInt8(-128));

-- Every Int8 and Int16 dividend, constant and column divisor.
SELECT
    count(),
    countIf(positiveModulo(a, toInt8(-128)) != (toInt16(a) % 128 + 128) % 128),
    countIf(positiveModulo(a, materialize(toInt8(-128))) != (toInt16(a) % 128 + 128) % 128),
    countIf(isNull(positiveModuloOrNull(a, materialize(toInt8(-128)))) OR positiveModuloOrNull(a, materialize(toInt8(-128))) != (toInt16(a) % 128 + 128) % 128)
FROM (SELECT toInt8(number - 128) AS a FROM numbers(256));
SELECT
    count(),
    countIf(positiveModulo(a, materialize(toInt16(-32768))) != (toInt32(a) % 32768 + 32768) % 32768)
FROM (SELECT toInt16(number - 32768) AS a FROM numbers(65536));

-- Floating-point divisor at its lowest value, and a floating-point dividend with the most negative integer divisor.
SELECT
    positiveModulo(toInt8(-1), toFloat32(-3.4028234663852886e38)),
    positiveModulo(toInt8(-1), -1.7976931348623157e308),
    positiveModulo(toFloat64(-1), toInt64(-9223372036854775808));

-- Unchanged: other divisors, and the cases that still have no result.
SELECT positiveModulo(toInt8(-1), toInt8(-127)), positiveModulo(toInt8(-1), toInt8(127)), positiveModulo(toInt8(-1), toUInt8(255)), positiveModulo(toInt8(1), toInt8(-128));
SELECT positiveModuloOrNull(toInt8(-1), toInt8(0)), positiveModuloOrNull(toInt8(-128), toInt8(-1));
SELECT positiveModulo(toInt8(-1), toInt8(0)); -- { serverError ILLEGAL_DIVISION }
