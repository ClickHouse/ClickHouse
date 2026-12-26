-- `TRUNCATE` and `DROP` of a `TimeSeries` table check `max_table_size_to_drop` for all its inner tables before the first
-- of them is changed: a query that is refused changes nothing.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_alias;
DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The tags table is much bigger than the other inner tables, which are truncated or dropped before it.
INSERT INTO ts (metric_name, tags, samples)
SELECT 'm', map('host', randomPrintableASCII(1000)), [(toDateTime64(now(), 3), 1.)]
FROM numbers(1000);

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

TRUNCATE TABLE ts SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

DROP TABLE ts SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

-- `TRUNCATE` through an `Alias` checks the inner tables too.
CREATE TABLE ts_alias ENGINE = Alias(currentDatabase(), 'ts');

TRUNCATE TABLE ts_alias SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

TRUNCATE TABLE ts_alias SETTINGS max_table_size_to_drop = 0;

SELECT splitByChar('.', name)[3] AS inner, total_rows FROM system.tables
WHERE database = currentDatabase() AND name LIKE '.inner%' ORDER BY inner;

DROP TABLE ts_alias;
DROP TABLE ts;
