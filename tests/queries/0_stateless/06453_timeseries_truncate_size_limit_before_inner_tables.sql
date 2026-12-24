-- `TRUNCATE` of a `TimeSeries` table checks `max_table_size_to_drop` for all its inner tables before the first of them
-- is truncated: a query that is refused changes nothing.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The tags table is much bigger than the other inner tables, which are truncated before it.
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map('host', randomPrintableASCII(1000)), [(toDateTime64('2026-12-22 00:00:00', 3), 1.)]
FROM numbers(1000);

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

TRUNCATE TABLE ts SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

TRUNCATE TABLE ts SETTINGS max_table_size_to_drop = 0;

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

DROP TABLE ts;
