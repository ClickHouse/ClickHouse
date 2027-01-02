-- Skipping the columns of `RowBinaryWithNamesAndTypes` that are not in the table.

INSERT INTO FUNCTION file(currentDatabase() || '_06415.bin', RowBinaryWithNamesAndTypes)
SELECT number AS a, toString(number) AS s, [number, 1] AS arr, map('k', number) AS m, toNullable(number) AS n,
    toLowCardinality(toString(number % 3)) AS lc, (number, 'x')::Tuple(UInt64, String) AS t, toDecimal64(number, 3) AS d,
    toDateTime64(number, 3, 'UTC') AS dt, toUUID('00000000-0000-0000-0000-000000000001') AS u
FROM numbers(1000)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), sum(a) FROM file(currentDatabase() || '_06415.bin', RowBinaryWithNamesAndTypes, 'a UInt64')
SETTINGS input_format_skip_unknown_fields = 1;

SELECT count(), sum(a), sum(d) FROM file(currentDatabase() || '_06415.bin', RowBinaryWithNamesAndTypes, 'd Decimal64(3), a UInt64')
SETTINGS input_format_skip_unknown_fields = 1, max_read_buffer_size = 7;

-- An unknown column marked as default has no value: its type is not used.
SELECT y FROM format(
    'RowBinaryWithNamesAndTypesAndDefaults', 'y UInt8',
    concat(unhex('02016a0179'), char(length('JSON(x Map(UInt64, UInt8))')), 'JSON(x Map(UInt64, UInt8))', unhex('05'), 'UInt8', unhex('01002a')))
SETTINGS input_format_skip_unknown_fields = 1, input_format_with_names_use_header = 1, input_format_with_types_use_header = 1;

-- Skipped columns of equal types, including `JSON`.
INSERT INTO FUNCTION file(currentDatabase() || '_06415_json.bin', RowBinaryWithNamesAndTypes)
SELECT ('{"a":' || toString(number) || '}')::JSON AS j1, number AS a, ('{"b":[' || toString(number) || ',1]}')::JSON AS j2,
    toString(number) AS s1, ('{"c":"' || toString(number) || '"}')::JSON(c String) AS j3, toString(number * 2) AS s2,
    ('{"d":' || toString(number) || '}')::JSON AS j4
FROM numbers(1000)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), sum(a) FROM file(currentDatabase() || '_06415_json.bin', RowBinaryWithNamesAndTypes, 'a UInt64')
SETTINGS input_format_skip_unknown_fields = 1;

SELECT count(), sum(a), sum(toUInt64(s2)) FROM file(currentDatabase() || '_06415_json.bin', RowBinaryWithNamesAndTypes, 's2 String, a UInt64')
SETTINGS input_format_skip_unknown_fields = 1, max_read_buffer_size = 5;

INSERT INTO FUNCTION file(currentDatabase() || '_06415_json_string.bin', RowBinaryWithNamesAndTypes)
SELECT * FROM file(currentDatabase() || '_06415_json.bin', RowBinaryWithNamesAndTypes)
SETTINGS engine_file_truncate_on_insert = 1, output_format_binary_write_json_as_string = 1;

SELECT count(), sum(a), sum(toUInt64(s2)) FROM file(currentDatabase() || '_06415_json_string.bin', RowBinaryWithNamesAndTypes, 's2 String, a UInt64')
SETTINGS input_format_skip_unknown_fields = 1, input_format_binary_read_json_as_string = 1;

-- Skipped `JSON` columns whose types differ only in the time zone of a typed path.
WITH 'JSON(t DateTime(\'Asia/Tokyo\'))' AS j1, 'JSON(t DateTime(\'UTC\'))' AS j2, '{"t":"2020-01-01 12:00:00"}' AS v1, '{"t":"1970-01-01 01:00:00"}' AS v2
SELECT x FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('03016101620178'), char(length(j1)), j1, char(length(j2)), j2, unhex('0555496e7438'), char(length(v1)), v1, char(length(v2)), v2, char(42)))
SETTINGS input_format_skip_unknown_fields = 1, input_format_binary_read_json_as_string = 1, date_time_overflow_behavior = 'throw';

WITH 'JSON(t DateTime(\'UTC\'))' AS j1, 'JSON(t DateTime(\'Asia/Tokyo\'))' AS j2, '{"t":"1970-01-01 01:00:00"}' AS v1, '{"t":"1970-01-01 01:00:00"}' AS v2
SELECT x FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('03016101620178'), char(length(j1)), j1, char(length(j2)), j2, unhex('0555496e7438'), char(length(v1)), v1, char(length(v2)), v2, char(42)))
SETTINGS input_format_skip_unknown_fields = 1, input_format_binary_read_json_as_string = 1, date_time_overflow_behavior = 'throw'; -- { serverError INCORRECT_DATA }

-- Skipped columns of nested types with `Map` and `JSON` elements.
WITH 'Tuple(Map(UInt8, UInt8))' AS t
SELECT count(), sum(x) FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('0201610178'), char(length(t)), t, unhex('0555496e7438'), repeat(unhex('002a'), 1000)))
SETTINGS input_format_skip_unknown_fields = 1;

WITH 'Tuple(a Tuple(b UInt8), `a.b` JSON)' AS t, '{"a":[0,[0],0]}' AS j
SELECT count(), sum(x) FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('02017a0178'), char(length(t)), t, unhex('0555496e7438'), repeat(concat(char(0), char(length(j)), j, char(42)), 1000)))
SETTINGS input_format_skip_unknown_fields = 1, input_format_binary_read_json_as_string = 1;

-- Skipped columns whose bytes differ from the binary form of a `Field`.
WITH 'AggregateFunction(count)' AS t
SELECT x FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('02017801730555496e7438'), char(length(t)), t, unhex('050107010101')))
SETTINGS input_format_skip_unknown_fields = 1;

WITH 'AggregateFunction(count)' AS t
SELECT x FROM format('RowBinaryWithNamesAndTypesAndDefaults', 'x UInt8',
    concat(unhex('02017801730555496e7438'), char(length(t)), t, unhex('0005000100070100010001')))
SETTINGS input_format_skip_unknown_fields = 1;

-- The states take much more memory than their bytes in the data.
WITH 'AggregateFunction(uniqUpTo(100), UInt64)' AS t
SELECT count(), sum(x) FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(char(17), repeat(unhex('0173'), 16), unhex('0178'), repeat(concat(char(length(t)), t), 16), unhex('0555496e7438'),
        repeat(concat(repeat(char(0), 16), char(42)), 16000)))
SETTINGS input_format_skip_unknown_fields = 1, max_memory_usage = '100M';

INSERT INTO FUNCTION file(currentDatabase() || '_06415_composite.bin', RowBinaryWithNamesAndTypes)
SELECT number AS a,
    number::Variant(UInt64, String) AS v,
    [number::Variant(UInt64, String), 'x'::Variant(UInt64, String)] AS av,
    (number, 's'::Variant(UInt64, String))::Tuple(UInt64, Variant(UInt64, String)) AS tv,
    map('k', number::Variant(UInt64, String)) AS mv,
    ('{"p":' || toString(number) || '}')::JSON(p Variant(UInt64, String)) AS jv,
    (1., 2.)::Point::Geometry AS g,
    initializeAggregation('countState', number) AS s,
    [initializeAggregation('uniqState', number), initializeAggregation('uniqState', number + 1)] AS sa,
    initializeAggregation('groupArrayState', toString(number))::Dynamic AS ds,
    [number::Variant(UInt64, String)]::Dynamic AS dv,
    number + 1 AS b
FROM numbers(1000)
SETTINGS engine_file_truncate_on_insert = 1;

SELECT count(), sum(a), sum(b) FROM file(currentDatabase() || '_06415_composite.bin', RowBinaryWithNamesAndTypes, 'a UInt64, b UInt64')
SETTINGS input_format_skip_unknown_fields = 1;

-- A skipped array of empty tuples takes no memory per element.
WITH 'Array(Tuple())' AS t
SELECT x FROM format('RowBinaryWithNamesAndTypes', 'x UInt8',
    concat(unhex('0201650178'), char(length(t)), t, unhex('0555496e743880808080012a')))
SETTINGS input_format_skip_unknown_fields = 1, max_memory_usage = '1G';
