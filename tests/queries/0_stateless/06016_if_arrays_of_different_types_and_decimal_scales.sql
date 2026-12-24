-- The function `if` converts arrays of numbers of different types, and decimals with different scales,
-- to the type of the result, and then selects the values.
-- Arrays of decimals with different scales used to be put into one array as they are stored (`[0.15]` instead of `[1.5]`),
-- and decimals with different scales that are not in arrays used to be refused:
-- https://github.com/ClickHouse/ClickHouse/issues/29831

SELECT 'Arrays of integers of different types';
SELECT if(number % 2 = 0, [toUInt8(number), toUInt8(255)], [toInt32(number) - 3, toInt32(100000), toInt32(-1)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toUInt8(1), toUInt8(255)], [toInt32(number) - 3, toInt32(100000), toInt32(-1)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toUInt8(number), toUInt8(255)], [toInt32(-7), toInt32(100000), toInt32(-1)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toUInt8(1), toUInt8(255)], [toInt32(-7), toInt32(100000), toInt32(-1)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toUInt128(number), toUInt128('340282366920938463463374607431768211455')], [toUInt8(number)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toInt8(number), toInt8(-128)], [toInt256(number) - 2, toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968')]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, emptyArrayUInt8(), [toUInt64(number), toUInt64(18446744073709551615)]) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Arrays of integers and floating point numbers';
SELECT if(number % 2 = 0, [toUInt16(number), toUInt16(65535)], [toFloat32(number) / 2, toFloat32(-0.25)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toFloat64(number) / 4], materialize([toInt32(-2147483648), toInt32(2147483647)])) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Arrays of decimals and integers';
SELECT if(number % 2 = 0, [toDecimal32(number, 2) / 4, toDecimal32(1.25, 2)], [toUInt8(number), toUInt8(7)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toInt16(-number)], [toDecimal128(number, 5) / 8]) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Arrays of decimals with different scales';
SELECT if(number % 2 = 0, [toDecimal32(number, 1) / 2, toDecimal32(1.5, 1)], [toDecimal64(number, 3) / 8, toDecimal64(2.125, 3), toDecimal64(-0.001, 3)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toDecimal32(1.5, 1)], [toDecimal64(number, 3) / 8, toDecimal64(2.125, 3), toDecimal64(-0.001, 3)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toDecimal32(number, 1) / 2, toDecimal32(1.5, 1)], [toDecimal64(2.125, 3), toDecimal64(-0.001, 3)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toDecimal32(1.5, 1)], [toDecimal64(2.125, 3), toDecimal64(-0.001, 3)]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toDecimal256(number, 10) / 16], [toDecimal32(number, 4) / 4]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toDecimal64(number, 2) / 4], [toDecimal32(number, 2) / 2]) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Decimals with different scales';
SELECT if(number % 2 = 0, toDecimal32(number, 1) / 2, toDecimal64(number, 3) / 8) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, toDecimal32(1.5, 1), toDecimal64(number, 3) / 8) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, toDecimal32(number, 1) / 2, toDecimal64(2.125, 3)) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, toDecimal32(1.5, 1), toDecimal64(2.125, 3)) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, toDecimal128(number, 20) / 16, toDecimal256(number, 40) / 32) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, toDecimal64(-1.5, 5), toDecimal32(number, 0)) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Decimals with different scales that are Nullable or are selected by a Nullable condition';
SELECT if(number % 2 = 0, toNullable(toDecimal32(number, 1) / 2), toDecimal64(number, 3) / 8) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, if(number = 2, NULL, toDecimal32(1.5, 1)), materialize(toNullable(toDecimal64(2.125, 3)))) AS x, toTypeName(x) FROM numbers(4);
SELECT if(if(number = 1, NULL, number % 2 = 0), toDecimal32(1.5, 1), toDecimal64(number, 3) / 8) AS x, toTypeName(x) FROM numbers(4);

SELECT 'Decimals with different scales inside of other types';
SELECT if(number % 2 = 0, (toDecimal32(1.5, 1), number), (toDecimal64(2.125, 3), 100)) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, map(number, toDecimal32(1.5, 1)), map(100, toDecimal64(2.125, 3))) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [[toDecimal32(1.5, 1)], []], [[toDecimal64(number, 3) / 8, toDecimal64(2.125, 3)]]) AS x, toTypeName(x) FROM numbers(4);
SELECT if(number % 2 = 0, [toNullable(toDecimal32(1.5, 1)), NULL], [toDecimal64(number, 3) / 8]) AS x, toTypeName(x) FROM numbers(4);

SELECT 'multiIf with one condition';
SELECT multiIf(number % 2 = 0, toDecimal32(1.5, 1), toDecimal64(number, 3) / 8) AS x, toTypeName(x) FROM numbers(4);
SELECT multiIf(number > 3, CAST('1', 'Decimal64(0)'), CAST('1', 'Decimal64(3)')) AS x, toTypeName(x) FROM numbers(1);

SELECT 'The same results as multiIf';
SELECT count(), countIf(a = b), countIf(c = d)
FROM
(
    SELECT
        if(number % 3 = 0, toDecimal32(number, 1) / 2, toDecimal64(number, 4) / 16) AS a,
        multiIf(number % 3 = 0, toDecimal32(number, 1) / 2, toDecimal64(number, 4) / 16) AS b,
        if(number % 3 = 0, [toDecimal32(number, 1) / 2], [toDecimal64(number, 4) / 16, toDecimal64(1, 4)]) AS c,
        multiIf(number % 3 = 0, [toDecimal32(number, 1) / 2], [toDecimal64(number, 4) / 16, toDecimal64(1, 4)]) AS d
    FROM numbers(1000)
)
SETTINGS optimize_multiif_to_if = 0;

SELECT 'A value that does not fit into the type of the result';
SELECT if(number > 3, CAST('999999999', 'Decimal32(0)'), CAST('1', 'Decimal32(3)')) FROM numbers(4); -- { serverError DECIMAL_OVERFLOW }
SELECT if(number % 2 = 0, toDecimal32(number, 3), toDecimal32(999999999 - number, 0)) FROM numbers(4); -- { serverError DECIMAL_OVERFLOW }
SELECT if(number % 2 = 0, [toDecimal32(number, 3)], [toDecimal32(999999999 - number, 0)]) FROM numbers(4); -- { serverError DECIMAL_OVERFLOW }

SELECT 'The same with and without the compilation of expressions';
SET min_count_to_compile_expression = 0;
SELECT if(number % 2 = 0, toDecimal32(number, 1) / 2, toDecimal64(number, 3) / 8) + 1 AS x, toTypeName(x) FROM numbers(4) SETTINGS compile_expressions = 1;
SELECT if(number % 2 = 0, toDecimal32(number, 1) / 2, toDecimal64(number, 3) / 8) + 1 AS x, toTypeName(x) FROM numbers(4) SETTINGS compile_expressions = 0;
SELECT if(number % 2 = 0, toNullable(toDecimal32(1.5, 1)), toDecimal128(number, 20) / 16) AS x, toTypeName(x) FROM numbers(4) SETTINGS compile_expressions = 1;
SELECT if(number % 2 = 0, toNullable(toDecimal32(1.5, 1)), toDecimal128(number, 20) / 16) AS x, toTypeName(x) FROM numbers(4) SETTINGS compile_expressions = 0;
