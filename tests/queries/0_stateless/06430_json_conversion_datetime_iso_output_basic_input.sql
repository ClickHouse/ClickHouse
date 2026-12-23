-- A JSON conversion through text must read back the DateTime values it writes under date_time_output_format = 'iso'
-- and date_time_input_format = 'basic'.
SET json_use_optimized_type_conversion = 0, date_time_output_format = 'iso', date_time_input_format = 'basic';

SELECT toUnixTimestamp(CAST('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(d DateTime64(3, ''UTC''))').d);
SELECT toUnixTimestamp(accurateCastOrNull('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(d DateTime64(3, ''UTC''))').d);
SELECT toUnixTimestamp(CAST(tuple(toDateTime('2026-01-01 00:00:00', 'UTC'))::Tuple(d DateTime('UTC')), 'JSON(d DateTime64(3, ''UTC''))').d);
-- A removed typed path is inferred back as DateTime.
SELECT dynamicType(CAST('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(e UInt8)').d);
-- A string is still inferred with date_time_input_format = 'basic'.
SELECT dynamicType(CAST(map('s', 'Jan 1 2026'), 'JSON').s);
