SELECT multiIf(number % 3 = 0, toDateTime('2020-01-01 00:00:00', 'UTC'), number % 3 = 1, toDateTime('2020-01-02 00:00:00', 'UTC'), toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC')) FROM numbers(6);
SELECT multiIf(number % 3 = 0, toDecimal32(1.5, 1), number % 3 = 1, toDecimal32(2.5, 1), toDecimal64(3.25, 2)) FROM numbers(6);
SELECT multiIf(number % 4 = 0, toInt8(-1), number % 4 = 1, toUInt8(200), number % 4 = 2, toInt8(-2), toUInt8(201)) AS x, toTypeName(x) FROM numbers(8);
SELECT multiIf(number % 4 = 0, toUInt8(number), number % 4 = 1, 1000, number % 4 = 2, toUInt8(number + 1), toUInt8(7)) FROM numbers(8);
SELECT multiIf(number % 4 = 0, 'a', number % 4 = 1, 'b', number % 4 = 2, 'c', 'd') AS x, toTypeName(x) FROM numbers(8) SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;
SELECT CASE WHEN number % 3 = 0 THEN 'a' WHEN number % 3 = 1 THEN 'b' END AS x, toTypeName(x) FROM numbers(6) SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;
SELECT multiIf(number % 4 = 0, [1], number % 4 = 1, [1000], number % 4 = 2, [2], [3]) AS x, toTypeName(x) FROM numbers(8);
SELECT multiIf(number % 4 = 0, 1, number % 4 = 1, 'a', number % 4 = 2, 2, 'b') AS x, toTypeName(x) FROM numbers(8) SETTINGS use_variant_as_common_type = 1;
SELECT multiIf(number % 4 = 0, toNullable(toUInt8(1)), number % 4 = 1, toUInt8(2), number % 4 = 2, toNullable(toUInt8(3)), toUInt16(300)) AS x, toTypeName(x) FROM numbers(8);
