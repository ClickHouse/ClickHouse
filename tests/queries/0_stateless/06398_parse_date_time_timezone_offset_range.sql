-- The `%z` time zone offset of `parseDateTime` rejects hours and minutes out of range, as the Joda `Z` does.
-- https://github.com/ClickHouse/ClickHouse/issues/144813

SELECT parseDateTimeOrNull('2024-01-02 +0060', '%F %z', 'UTC'), parseDateTimeOrNull('2024-01-02 +2400', '%F %z', 'UTC');
SELECT parseDateTime64OrNull('2024-01-02 -0099', '%F %z', 'UTC'), parseDateTime64OrNull('2024-01-02 -9900', '%F %z', 'UTC');
SELECT parseDateTimeOrNull('2024-01-02 +2359', '%F %z', 'UTC'), parseDateTimeOrNull('2024-01-02 -2359', '%F %z', 'UTC');

SELECT parseDateTime('2024-01-02 +0060', '%F %z', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('2024-01-02 +2400', '%F %z', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
