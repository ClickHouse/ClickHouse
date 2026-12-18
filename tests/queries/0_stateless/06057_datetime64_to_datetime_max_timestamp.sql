-- https://github.com/ClickHouse/ClickHouse/issues/138119
-- The maximum DateTime value (UInt32 max, 2106-02-07 06:28:15 UTC) must be accepted
-- when converting from DateTime64 under date_time_overflow_behavior = 'throw'.

SET date_time_overflow_behavior = 'throw';

-- Exactly the maximum: must succeed.
SELECT CAST(toDateTime64('2106-02-07 06:28:15', 0, 'UTC') AS DateTime('UTC'));
-- Fractional part is dropped, so this is still the maximum.
SELECT CAST(toDateTime64('2106-02-07 06:28:15.999', 3, 'UTC') AS DateTime('UTC'));
-- Same through the values table function (convertFieldToType path).
SELECT c FROM values('c DateTime(''UTC'')', toDateTime64('2106-02-07 06:28:15', 0, 'UTC'));

-- One second above the maximum: must still throw.
SELECT CAST(toDateTime64('2106-02-07 06:28:16', 0, 'UTC') AS DateTime('UTC')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c DateTime(''UTC'')', toDateTime64('2106-02-07 06:28:16', 0, 'UTC')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- Saturate: the maximum is unchanged, and above the maximum is clamped to it.
SET date_time_overflow_behavior = 'saturate';
SELECT CAST(toDateTime64('2106-02-07 06:28:15', 0, 'UTC') AS DateTime('UTC'));
SELECT CAST(toDateTime64('2106-02-07 06:28:16', 0, 'UTC') AS DateTime('UTC'));