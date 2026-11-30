-- A constant `NULL` time zone makes `hop`, `hopStart` and `hopEnd` return `NULL`, also for multi-hour intervals,
-- for which the monotonicity check looks up the time zone.

SELECT hop(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 2 HOUR, CAST(NULL, 'Nullable(String)'));
SELECT hopStart(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 1 HOUR, CAST(NULL, 'Nullable(String)'));
SELECT hopEnd(toDateTime('2026-01-01', 'UTC'), INTERVAL 2 HOUR, INTERVAL 4 HOUR, CAST(NULL, 'Nullable(String)'));

SELECT hop(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 2 HOUR, NULL);
SELECT hopStart(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 1 HOUR, NULL);
SELECT hopEnd(toDateTime('2026-01-01', 'UTC'), INTERVAL 2 HOUR, INTERVAL 4 HOUR, NULL);

SELECT hop(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 2 HOUR, CAST(NULL, 'LowCardinality(Nullable(String))'));
SELECT hopStart(toDateTime('2026-01-01', 'UTC'), INTERVAL 1 HOUR, INTERVAL 1 HOUR, CAST(NULL, 'LowCardinality(Nullable(String))'));
SELECT hopEnd(toDateTime('2026-01-01', 'UTC'), INTERVAL 2 HOUR, INTERVAL 4 HOUR, CAST(NULL, 'LowCardinality(Nullable(String))'));

-- The same over a table column.
SELECT hopStart(number::DateTime('UTC'), INTERVAL 1 HOUR, INTERVAL 3 HOUR, NULL) FROM numbers(2);
