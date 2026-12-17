-- Tags: no-fasttest

SET enable_time_time64_type = 1;
SET session_timezone = 'UTC';

-- Time from numeric value (45045 = 12:30:45 as seconds since midnight)
SELECT 'Time from Int64 numeric';
SELECT JSONExtract('{"t": 45045}', 't', 'Time');

-- Time from numeric zero
SELECT 'Time from zero';
SELECT JSONExtract('{"t": 0}', 't', 'Time');

-- Time from string (already works, sanity check)
SELECT 'Time from string';
SELECT JSONExtract('{"t": "12:30:45"}', 't', 'Time');

-- Time64 from numeric value (already works, sanity check)
SELECT 'Time64 from Int64 numeric';
SELECT JSONExtract('{"t": 45045123}', 't', 'Time64(3)');

-- DateTime from numeric value (same bug as TimeNode)
SELECT 'DateTime from Int64 numeric';
SELECT JSONExtract('{"t": 1234567890}', 't', 'DateTime') SETTINGS date_time_output_format = 'iso';

-- DateTime from string (already works, sanity check)
SELECT 'DateTime from string';
SELECT JSONExtract('{"t": "2009-02-13 23:31:30"}', 't', 'DateTime') SETTINGS date_time_output_format = 'iso';

-- DateTime64 from a raw scaled value (ticks): since 26.8 an unquoted number is a Unix timestamp in
-- seconds by default, so reading it as the raw scaled value needs the compatibility setting.
SELECT 'DateTime64 from Int64 numeric';
SELECT JSONExtract('{"t": 1234567890123}', 't', 'DateTime64(3)') SETTINGS date_time_output_format = 'iso', input_format_read_datetime_number_as_raw_value = 1;

-- Large UInt64 value that is genuinely UInt64 (> INT64_MAX) for DateTime
SELECT 'DateTime from large UInt64';
SELECT JSONExtract('{"t": 4294967295}', 't', 'DateTime') SETTINGS date_time_output_format = 'iso';

-- DateTime from Int64
SELECT 'DateTime from Int64';
SELECT JSONExtract('{"t": 1}', 't', 'DateTime');
SELECT JSONExtract('{"t": 1234567890}', 't', 'DateTime');
SELECT JSONExtract('{"t": -1}', 't', 'DateTime');
SELECT JSONExtract('{"t": -1234567890}', 't', 'DateTime');

-- RapidJSON types every non-negative integer as UInt64.
SELECT 'Time64 out of range, RapidJSON';
SELECT JSONExtract('{"t": 3600000000}', 't', 'Nullable(Time64(3))') SETTINGS allow_simdjson = 0;
SELECT JSONExtract('{"t": -3600000000}', 't', 'Nullable(Time64(3))') SETTINGS allow_simdjson = 0;
SELECT JSONExtract('{"t": 3599999999}', 't', 'Nullable(Time64(3))') SETTINGS allow_simdjson = 0;
SELECT variantType(JSONExtract('{"t": 1700000000123}', 't', 'Variant(String, Time64(3))')) SETTINGS allow_simdjson = 0;
SELECT CAST('{"t": 3600000000}' AS JSON(t Time64(3))) SETTINGS allow_simdjson = 0; -- { serverError INCORRECT_DATA }
