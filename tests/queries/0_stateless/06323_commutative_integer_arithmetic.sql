SET compile_expressions = 0;

-- Different widths and signedness make it observable if the loop reads either column as the other type.
SELECT
    b + a, b * a, bitAnd(a, b), bitOr(b, a), bitXor(a, b),
    a + toUInt32(65537), toInt8(-2) * b, bitXor(toInt8(-2), b)
FROM values('a Int8, b UInt32', (-3, 65539), (7, 131074))
ORDER BY a;

WITH bitShiftLeft(toUInt128(1), 64) AS high
SELECT high + toInt8(-3), toInt8(number) + high, high + toInt8(number)
FROM numbers(2);
