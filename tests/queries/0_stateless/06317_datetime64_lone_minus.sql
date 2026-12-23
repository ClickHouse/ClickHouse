-- A minus sign without digits is not a DateTime64 timestamp, while a short negative timestamp still is.
SET date_time_input_format = 'basic';
SET cast_string_to_date_time_mode = 'basic';

SELECT CAST('-' AS DateTime64(3, 'UTC')); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64OrNull('-', 3, 'UTC');
SELECT * FROM format(CSV, 'd DateTime64(3, \'UTC\'), x UInt8', '-,1'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT toUnixTimestamp64Milli(toDateTime64('-12', 3, 'UTC')), toUnixTimestamp64Milli(toDateTime64OrNull('-12', 3, 'UTC'));
SELECT toUnixTimestamp64Milli(toDateTime64('-0.5', 3, 'UTC')), toUnixTimestamp64Milli(toDateTime64OrNull('-0.5', 3, 'UTC'));
