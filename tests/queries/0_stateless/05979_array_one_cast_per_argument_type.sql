SELECT [toDateTime('2020-01-01 00:00:00', 'UTC'), toDateTime('2020-01-02 00:00:00', 'UTC'), toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC')];
SELECT [toDecimal32(1.5, 1), toDecimal32(2.5, 1), toDecimal64(3.25, 2)];
SELECT [toUInt8(number), 1000, toUInt8(number + 1), toUInt8(7)] FROM numbers(3);
SELECT [(1, 'a'), (2, 'b'), (300, 'c'), (3, 'd')];
SELECT map(1, 'a', 2, 'b', 1000, 'c');
SELECT array(1, 'a', 2, 'b', 300) AS x, toTypeName(x) SETTINGS use_variant_as_common_type = 1;
