-- The unary math functions convert the arguments of the 512-bit types to `Float64` apart from the other types.

SELECT
    i,
    round(exp(i), 6), exp2(i), exp10(i), round(sin(i), 6), round(atan(i), 6), round(tanh(i), 6), round(sigmoid(i), 6),
    round(log(u), 6), round(log2(u), 6), round(log10(u), 6), round(sqrt(u), 6), round(cbrt(u), 6),
    round(exp(d), 6), round(cos(d), 6), round(tan(d), 6), round(radians(d), 6), toTypeName(exp(d))
FROM
(
    SELECT
        arrayJoin([toInt512(-3), toInt512(0), toInt512(2), toInt512(8)]) AS i,
        toUInt512(abs(i)) AS u,
        toDecimal512(i, 3) / 4 AS d
);

SELECT round(sin(toInt512(1)), 6) FROM numbers(3);
SELECT exp2(toNullable(toUInt512(10))), exp2(CAST(NULL AS Nullable(Int512))), toTypeName(exp2(toNullable(toUInt512(10))));
SELECT log10(toUInt512('1' || repeat('0', 150))), log10(toDecimal512('1' || repeat('0', 70), 5));

SELECT sum(exp2(toInt512(number % 4))), round(max(sqrt(toDecimal512(number, 4))), 6), round(min(sin(toUInt512(number))), 6) FROM numbers(100003);
