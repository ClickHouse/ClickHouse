-- A `Date` or `DateTime` constant must be converted to the date or time alternative of a `Variant`,
-- not inserted into it as a raw number (a `Date` day number read as `DateTime` seconds).
-- https://github.com/ClickHouse/ClickHouse/issues/138564
SET session_timezone = 'UTC';

SELECT toDateTime('2020-01-01 00:00:00')::Variant(DateTime, String) IN (toDate('2020-01-01'));
SELECT toDateTime('1970-01-01 05:04:22')::Variant(DateTime, String) IN (toDate('2020-01-01'));
SELECT toDate('2020-01-01')::Variant(Date, String) IN (toDateTime('1970-01-01 05:04:22'));
SELECT 18262::UInt32::Variant(UInt32, String) IN (toDate('2020-01-01'));

SELECT x, variantType(x) FROM values('x Variant(DateTime, String)', toDate('2020-01-01'));
SELECT x, variantType(x) FROM values('x Variant(Date, String)', toDateTime('1970-01-01 05:04:22'));
SELECT x, variantType(x) FROM values('x Variant(LowCardinality(DateTime), String)', toDate('2020-01-01')) SETTINGS allow_suspicious_low_cardinality_types = 1;
