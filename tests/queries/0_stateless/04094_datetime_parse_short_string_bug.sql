-- Test for https://github.com/ClickHouse/ClickHouse/issues/30383
-- The optimistic path of the basic `DateTime` parser peeks at the data after the value, which may belong to
-- the next field, and must not take it for the time of day or accept non-digits as the digits of a date.

SET date_time_input_format = 'basic', cast_string_to_date_time_mode = 'basic';

DROP TABLE IF EXISTS t_datetime_short_string;
CREATE TABLE t_datetime_short_string (timestamp DateTime('UTC'), name String, device_id UInt8) ENGINE = MergeTree ORDER BY device_id;

-- The case from the issue: a 5-character string after a date-only value.
INSERT INTO t_datetime_short_string VALUES ('2021-10-12', 'aaaaa', 4);
INSERT INTO t_datetime_short_string VALUES ('2021-10-12', 'a', 1), ('2021-10-12', 'aa', 2), ('2021-10-12', 'aaa', 3);
INSERT INTO t_datetime_short_string VALUES ('2021-10-12', 'aaaa', 5), ('2021-10-12', 'aaaaaa', 6);
INSERT INTO t_datetime_short_string VALUES ('2021-10-12','aaaaa', 7);
INSERT INTO t_datetime_short_string VALUES ('2021-10-12 01:02:03', 'aaaaa', 8);

SELECT timestamp, name, device_id FROM t_datetime_short_string ORDER BY device_id;
DROP TABLE t_datetime_short_string;

SELECT * FROM format(CSV, 'timestamp DateTime(\'UTC\'), name String, device_id UInt8', '2021-10-12,aaaaa,4');
SELECT * FROM format(TSV, 'timestamp DateTime(\'UTC\'), name String, device_id UInt8', '2021-10-12\taaaaa\t4');

-- A date-only value followed by a space and the next field: the next field is not the time of day.
SELECT * FROM format(CustomSeparated, 'timestamp DateTime(\'UTC\'), name String', '2021-10-12 aaaaaaaaaaaa\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
SELECT * FROM format(CustomSeparated, 'timestamp DateTime64(3, \'UTC\'), name String', '2021-10-12 aaaaaaaaaaaa\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
SELECT * FROM format(CustomSeparated, 'timestamp DateTime(\'UTC\'), name String', '2021-10-12 01:02:03 aaaaaaaaaaaa\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
-- The same with a short next field, which the slow path reads.
SELECT * FROM format(CustomSeparated, 'timestamp DateTime(\'UTC\'), name String', '2021-10-12 abc\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
SELECT * FROM format(CustomSeparated, 'timestamp DateTime64(3, \'UTC\'), name String', '2021-10-12 abc\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
SELECT * FROM format(CustomSeparated, 'timestamp DateTime(\'UTC\'), name String', '2021-10-12 01:02:03 abc\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
-- A short next field that starts with digits, but does not have the shape of the time.
SELECT * FROM format(CustomSeparated, 'timestamp DateTime(\'UTC\'), name String', '2021-10-12 1abc\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
SELECT * FROM format(CustomSeparated, 'timestamp DateTime64(3, \'UTC\'), name String', '2021-10-12 12:3x\n')
SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ' ', input_format_custom_detect_header = 0;
-- A truncated time is still an error.
SELECT toDateTime('2021-10-12 12:3', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }

-- Non-digits in the year, month or day are rejected, with and without the data that the optimistic path needs.
SELECT toDateTime('2021-0:-12 01:02:03', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime('2021-10-0: 01:02:03', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime('2021-0:-12', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime('2021-10-0:', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64('2021-0:-12 01:02:03', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64('2021-10-0: 01:02:03', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64('2021-10-0:', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
-- Also when a fractional part follows the malformed date.
SELECT toDateTime64('2021-0:-12.123', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64('2021-10-0:.123', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64('2021-10-0:.1234567890123456789', 3, 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime('2021-10-12 0a:02:03', 'UTC'); -- { serverError CANNOT_PARSE_TEXT }

-- Valid values and Unix timestamps are still parsed.
SELECT toDateTime('2021-10-12', 'UTC'), toDateTime('2021-10-12 01:02:03', 'UTC'), toDateTime('1634000523', 'UTC');
SELECT toDateTime64('2021-10-12', 3, 'UTC'), toDateTime64('2021-10-12 01:02:03.456', 3, 'UTC');
-- Fractional Unix timestamps, short and long.
SELECT toDateTime64('1.5', 3, 'UTC'), toDateTime64('-1.5', 3, 'UTC'), toDateTime64('.5', 3, 'UTC'), toDateTime64('-.5', 3, 'UTC');
SELECT toDateTime64('1.5123456789012345678', 3, 'UTC'), toDateTime64('.5123456789012345678', 3, 'UTC'), toDateTime64('-.5123456789012345678', 3, 'UTC'), toDateTime64('2021-10-12.123', 3, 'UTC');
