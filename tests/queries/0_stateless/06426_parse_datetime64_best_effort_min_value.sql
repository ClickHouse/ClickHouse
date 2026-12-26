-- The minimum `DateTime64(9)` value is 1677-09-21 00:12:43.145224192 UTC, which is -9223372037 whole seconds
-- plus a positive fraction. The best effort parser must not overflow on `-9223372037 * 10^9` before adding it.

SELECT '-- the minimum value and the values just above it are parsed';
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffort('1677-09-21 00:12:43.145224192Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortOrNull('1677-09-21 00:12:43.145224192Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortOrZero('1677-09-21 00:12:43.145224192Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortUSOrNull('1677-09-21 00:12:43.145224192Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortOrNull('1677-09-21 00:12:43.145224193Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortOrNull('1677-09-21 00:12:43.9Z', 9, 'UTC'));
SELECT toUnixTimestamp64Nano(parseDateTime64BestEffortOrNull('1677-09-21 03:12:43.145224192+03:00', 9, 'UTC'));

SELECT '-- the same through casts and typed JSON paths with best effort parsing';
SELECT toUnixTimestamp64Nano(toDateTime64('1677-09-21 00:12:43.145224192', 9, 'UTC'))
SETTINGS cast_string_to_date_time_mode = 'best_effort';
SELECT toUnixTimestamp64Nano(CAST(map('a', '1677-09-21 00:12:43.145224192'), 'JSON(a DateTime64(9, \'UTC\'))').a)
SETTINGS date_time_input_format = 'best_effort';

SELECT '-- values below the minimum are still rejected';
SELECT parseDateTime64BestEffortOrNull('1677-09-21 00:12:43.145224191Z', 9, 'UTC');
SELECT parseDateTime64BestEffortOrNull('1677-09-21 00:12:43Z', 9, 'UTC');
SELECT parseDateTime64BestEffort('1677-09-21 00:12:43.145224191Z', 9, 'UTC'); -- { serverError DECIMAL_OVERFLOW }
