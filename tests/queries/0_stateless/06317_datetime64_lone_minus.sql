-- A minus sign or a dot without digits is not a DateTime64 timestamp, while a short negative timestamp still is.
SET date_time_input_format = 'basic';
SET cast_string_to_date_time_mode = 'basic';

SELECT CAST('-' AS DateTime64(3, 'UTC')); -- { serverError CANNOT_PARSE_DATETIME }
SELECT CAST('-.' AS DateTime64(3, 'UTC')); -- { serverError CANNOT_PARSE_DATETIME }
SELECT CAST('.' AS DateTime64(3, 'UTC')); -- { serverError CANNOT_PARSE_DATETIME }
SELECT toDateTime64OrNull('-', 3, 'UTC'), toDateTime64OrNull('-.', 3, 'UTC'), toDateTime64OrNull('.', 3, 'UTC');
SELECT * FROM format(CSV, 'd DateTime64(3, \'UTC\'), x UInt8', '-,1'); -- { serverError CANNOT_PARSE_DATETIME }

SELECT s, toUnixTimestamp64Milli(toDateTime64(s, 3, 'UTC')) AS throwing, toUnixTimestamp64Milli(toDateTime64OrNull(s, 3, 'UTC')) AS non_throwing
FROM (SELECT arrayJoin(['-12', '-0.5', '-.5', '.5', '0.', '-0.']) AS s);
