-- A value that already has N decimal places is returned as is: https://github.com/ClickHouse/ClickHouse/issues/79010
SELECT floor(0.0186, 5), floor(0.0384, 5), floor(0.58, 2), floor(-1.1, 2), ceil(1.1, 2), ceil(-0.58, 2), trunc(0.58, 2), trunc(-0.58, 2);
SELECT floor(4.73e21, -19), ceil(-4.73e21, -19), trunc(4.73e21, -19), trunc(-4.73e21, -19);
SELECT x, n, floor(x, n), ceil(x, n), trunc(x, n) FROM values('x Float64, n Int8', (0.58, 2), (-0.58, 2), (1.1, 2), (-1.1, 2), (4.73e21, -19), (-4.73e21, -19));

-- Zeros keep the sign of the argument, and the special values are returned as is.
SELECT floor(-0., 2), ceil(-0.003, 2), trunc(-0.003, 2), trunc(0.003, 2), ceil(-3., -2), trunc(-3., -2), floor(0., -2);
SELECT floor(nan, 2), ceil(inf, 2), trunc(-inf, 2), floor(nan, -2), ceil(inf, -2), trunc(-inf, -2);
SELECT ceil(5e-324, -1), floor(-5e-324, -1), ceil(5e-324, 1), floor(-5e-324, 1), trunc(5e-324, 1);

-- The same as for `Decimal`.
WITH toInt64(number) - 500000 AS k, k / 1000 AS x, CAST(k AS Decimal64(3)) / 1000 AS d
SELECT countIf(floor(x, 2) != toFloat64(floor(d, 2))), countIf(ceil(x, 2) != toFloat64(ceil(d, 2))), countIf(trunc(x, 2) != toFloat64(trunc(d, 2)))
FROM numbers(1000001);

-- Values next to a multiple of 10^-N: `floor` is the largest multiple that is not above the argument, `ceil` is the smallest one that is not below it.
WITH
    toFloat64(concat('1e', toString(n))) AS s,
    toFloat64(toInt64(sipHash64(number, 1) % toUInt64(exp2(1 + number % 49)))) * if(number % 2, 1, -1) / s AS multiple,
    reinterpretAsFloat64(reinterpretAsInt64(multiple) + toInt64(sipHash64(number, 2) % 5) - 2) AS x,
    round(x * s) AS k,
    multiIf((k + 1) / s <= x, (k + 1) / s, k / s <= x, k / s, (k - 1) / s) AS expected_floor,
    multiIf((k - 1) / s >= x, (k - 1) / s, k / s >= x, k / s, (k + 1) / s) AS expected_ceil
SELECT
    n,
    countIf(floor(x, n) != expected_floor),
    countIf(ceil(x, n) != expected_ceil),
    countIf(trunc(x, n) != if(x > 0, expected_floor, expected_ceil))
FROM (SELECT number, toInt8(1 + number % 19) AS n FROM numbers(190000))
WHERE multiple != 0
GROUP BY n ORDER BY n;

WITH
    toFloat64(concat('1e', toString(-n))) AS s,
    toFloat64(toInt64(sipHash64(number, 1) % toUInt64(exp2(1 + number % 49)))) * if(number % 2, 1, -1) * s AS multiple,
    reinterpretAsFloat64(reinterpretAsInt64(multiple) + toInt64(sipHash64(number, 2) % 5) - 2) AS x,
    round(x / s) AS k,
    multiIf((k + 1) * s <= x, (k + 1) * s, k * s <= x, k * s, (k - 1) * s) AS expected_floor,
    multiIf((k - 1) * s >= x, (k - 1) * s, k * s >= x, k * s, (k + 1) * s) AS expected_ceil
SELECT
    n,
    countIf(floor(x, n) != expected_floor),
    countIf(ceil(x, n) != expected_ceil),
    countIf(trunc(x, n) != if(x > 0, expected_floor, expected_ceil))
FROM (SELECT number, toInt8(-1 - number % 19) AS n FROM numbers(190000))
WHERE multiple != 0
GROUP BY n ORDER BY n DESC;

-- Values of any magnitude: the order with the argument, applying the function twice, and a constant N against a column.
WITH reinterpretAsFloat64(sipHash64(number)) AS x
SELECT
    countIf(floor(x, n) > x OR ceil(x, n) < x OR abs(trunc(x, n)) > abs(x)),
    countIf(floor(floor(x, n), n) != floor(x, n) OR ceil(ceil(x, n), n) != ceil(x, n) OR trunc(trunc(x, n), n) != trunc(x, n)),
    countIf(floor(x, 3) != floor(x, materialize(3)) OR ceil(x, 3) != ceil(x, materialize(3)) OR trunc(x, 3) != trunc(x, materialize(3))),
    countIf(floor(x, -3) != floor(x, materialize(-3)) OR ceil(x, -3) != ceil(x, materialize(-3)) OR trunc(x, -3) != trunc(x, materialize(-3)))
FROM (SELECT number, toInt8(number % 39 - 19) AS n FROM numbers(1000000))
WHERE isFinite(x);

-- If the next `Float64` is a step away or more, the argument is returned as is, also for a power of two.
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + number % 1024), 52)) AS x
SELECT countIf(floor(x, n) != x OR ceil(x, n) != x OR trunc(x, n) != x OR floor(-x, n) != -x OR ceil(-x, n) != -x OR trunc(-x, n) != -x)
FROM (SELECT number, toInt8(intDiv(number, 1024) - 19) AS n FROM numbers(1024 * 39))
WHERE x / exp2(52) * toFloat64(concat('1e', toString(n))) >= 1;
