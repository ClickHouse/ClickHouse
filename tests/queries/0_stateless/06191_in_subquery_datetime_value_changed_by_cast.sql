-- `IN` with a subquery converts the value to the type of the set. A `DateTime` value that this conversion changes
-- is not a member, as with a literal set: a date does not hold the time of day, a time not the date.
SET use_query_condition_cache = 0;

SELECT 'Date', toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toDate('2024-01-01')), toDateTime('2024-01-01 00:00:00', 'UTC') IN (SELECT toDate('2024-01-01'));
SELECT 'Date32', toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toDate32('2024-01-01')), toDateTime('2024-01-01 00:00:00', 'UTC') IN (SELECT toDate32('2024-01-01'));
SELECT 'time zone', toDateTime('2024-01-01 00:00:00', 'Asia/Tokyo') IN (SELECT toDate('2024-01-01')), toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo') IN (SELECT toDate('2024-01-01'));
SELECT 'time zone Date32', toDateTime('2024-01-01 00:00:00', 'Asia/Tokyo') IN (SELECT toDate32('2024-01-01')), toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo') IN (SELECT toDate32('2024-01-01'));
SELECT 'time zone Time', toDateTime('1970-01-01 12:34:56', 'America/New_York') IN (SELECT toTime('12:34:56'));
SELECT 'Time', toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toTime('12:34:56')), toDateTime('1970-01-01 12:34:56', 'UTC') IN (SELECT toTime('12:34:56')), toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toTime64('12:34:56', 3)), toDateTime('1970-01-01 12:34:56', 'UTC') IN (SELECT toTime64('12:34:56', 3));
SELECT 'exact', toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toDateTime64('2024-01-01 12:34:56', 3, 'UTC')), toDateTime('2024-01-01 12:34:56', 'UTC') IN (SELECT toDateTime('2024-01-01 21:34:56', 'Asia/Tokyo'));

DROP TABLE IF EXISTS t_datetime_in_date;
DROP TABLE IF EXISTS t_datetime_in_date_set;

CREATE TABLE t_datetime_in_date (ts DateTime('UTC')) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 1;
INSERT INTO t_datetime_in_date VALUES ('2023-12-31 23:59:59'), ('2024-01-01 00:00:00'), ('2024-01-01 00:00:01'), ('2024-01-01 12:34:56'), ('2024-01-02 00:00:00');

SELECT 'IN', arraySort(groupArrayIf(ts, ts IN (SELECT toDate('2024-01-01')))), arraySort(groupArrayIf(ts, ts NOT IN (SELECT toDate('2024-01-01')))) FROM t_datetime_in_date;
SELECT 'Date32', arraySort(groupArrayIf(ts, ts IN (SELECT toDate32('2024-01-01')))) FROM t_datetime_in_date;
SELECT 'Nullable', arraySort(groupArrayIf(ts, toNullable(ts) IN (SELECT toDate('2024-01-01')))) FROM t_datetime_in_date;
SELECT 'LowCardinality', arraySort(groupArrayIf(ts, toLowCardinality(ts) IN (SELECT toDate('2024-01-01')))) FROM t_datetime_in_date;
SELECT 'tuple', arraySort(groupArrayIf(ts, (ts, 1) IN (SELECT toDate('2024-01-01'), 1))) FROM t_datetime_in_date;
SELECT 'single tuple', arraySort(groupArrayIf(ts, tuple(ts) IN (SELECT tuple(toDate('2024-01-01'))))) FROM t_datetime_in_date;
SELECT 'Array', arraySort(groupArrayIf(ts, [ts] IN (SELECT [toDate('2024-01-01')]))) FROM t_datetime_in_date;
SELECT 'Map', arraySort(groupArrayIf(ts, map('a', ts) IN (SELECT map('a', toDate('2024-01-01'))))) FROM t_datetime_in_date;
SELECT 'Variant', arraySort(groupArrayIf(ts, CAST(ts, 'Variant(DateTime(\'UTC\'), String)') IN (SELECT toDate('2024-01-01')))) FROM t_datetime_in_date SETTINGS transform_null_in = 1;
SELECT 'Nullable set', arraySort(groupArrayIf(ts, ts IN (SELECT toNullable(toDate('2024-01-01'))))) FROM t_datetime_in_date SETTINGS transform_null_in = 1;

CREATE TABLE t_datetime_in_date_set (d Date) ENGINE = Set;
INSERT INTO t_datetime_in_date_set VALUES ('2024-01-01');
SELECT 'Set engine', arraySort(groupArrayIf(ts, ts IN t_datetime_in_date_set)) FROM t_datetime_in_date;

-- The result does not depend on the primary key.
SELECT count() FROM t_datetime_in_date WHERE ts IN (SELECT toDate('2024-01-01'));
SELECT count() FROM t_datetime_in_date WHERE ts IN (SELECT toDate('2024-01-01')) SETTINGS use_primary_key = 0;
SELECT count() FROM t_datetime_in_date WHERE ts NOT IN (SELECT toDate('2024-01-01'));
SELECT count() FROM t_datetime_in_date WHERE ts NOT IN (SELECT toDate('2024-01-01')) SETTINGS use_primary_key = 0;

-- The rewrite to a join keeps the set for such a key, and still joins a key of the same type.
SELECT count() FROM t_datetime_in_date WHERE ts IN (SELECT toDate('2024-01-01')) SETTINGS rewrite_in_to_join = 1;
SELECT 'rewrite Date', countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t_datetime_in_date WHERE ts IN (SELECT toDate('2024-01-01')) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);
SELECT 'rewrite same type', countIf(explain LIKE '%Join%') > 0
FROM (EXPLAIN SELECT count() FROM t_datetime_in_date WHERE ts IN (SELECT toDateTime('2024-01-01 00:00:00', 'UTC')) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);

DROP TABLE t_datetime_in_date;
DROP TABLE t_datetime_in_date_set;
