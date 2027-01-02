-- A nested `DateTime` / `DateTime64` constant converted to the `DateTime` alternative of `Variant(Date, DateTime, String)`
-- becomes a plain number (`43200` for `1970-01-01 12:00:00`), which `ColumnVariant` would insert into the earlier `Date`
-- alternative as a day number (`2088-04-11`). Such a set member must not match that date.

SET allow_suspicious_variant_types = 1, session_timezone = 'UTC';

DROP TABLE IF EXISTS t_arr;
CREATE TABLE t_arr (v Array(Variant(Date, DateTime, String))) ENGINE = Memory;
INSERT INTO t_arr SELECT [toDate(43200)];

SELECT 'array, DateTime64 source';
SELECT count() FROM t_arr WHERE v IN ([toDateTime64('1970-01-01 12:00:00', 3)]);
SELECT count() FROM t_arr WHERE v NOT IN ([toDateTime64('1970-01-01 12:00:00', 3)]);
SELECT 'array, DateTime source';
SELECT count() FROM t_arr WHERE v IN ([toDateTime('1970-01-01 12:00:00')]);
SELECT count() FROM t_arr WHERE v NOT IN ([toDateTime('1970-01-01 12:00:00')]);
SELECT 'array, Dynamic source';
SELECT count() FROM t_arr WHERE v IN (CAST([toDateTime64('1970-01-01 12:00:00', 3)], 'Array(Dynamic)'));
SELECT 'single-element tuple';
SELECT count() FROM t_arr WHERE v IN (tuple([toDateTime64('1970-01-01 12:00:00', 3)]));
SELECT 'the date itself still matches';
SELECT count() FROM t_arr WHERE v IN ([toDate(43200)]);

DROP TABLE t_arr;

DROP TABLE IF EXISTS t_map;
CREATE TABLE t_map (m Map(UInt8, Variant(Date, DateTime, String))) ENGINE = Memory;
INSERT INTO t_map SELECT map(1, toDate(43200));

SELECT 'map value';
SELECT count() FROM t_map WHERE m IN (map(1, toDateTime64('1970-01-01 12:00:00', 3)));
SELECT count() FROM t_map WHERE m NOT IN (map(1, toDateTime64('1970-01-01 12:00:00', 3)));

DROP TABLE t_map;

SELECT 'noon is not midnight, midnight matches';
SELECT CAST([toDate(0)], 'Array(Variant(Date, DateTime, String))') IN ([toDateTime('1970-01-01 12:00:00')]);
SELECT CAST([toDate(0)], 'Array(Variant(Date, DateTime, String))') IN ([toDateTime('1970-01-01 00:00:00')]);
