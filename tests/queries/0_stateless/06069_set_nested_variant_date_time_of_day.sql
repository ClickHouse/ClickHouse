-- A `DateTime` / `DateTime64` member of a composite constant on the right-hand side of `IN` is not representable
-- in a `Variant` member of the left-hand side through a `Date` / `Date32` alternative when it has a time of day:
-- `IN` must agree with `=`. Midnight is representable.

SET allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1;
SET session_timezone = 'UTC';

SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN ([toDateTime('2020-01-01 00:00:00')]);
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN ([toDateTime64('2020-01-01 12:00:00', 3)]);
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN ([toDateTime64('2020-01-01 00:00:00', 3)]);
SELECT CAST([toDate32('2020-01-01')], 'Array(Variant(Date32, String))') IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT CAST([toDate32('2020-01-01')], 'Array(Variant(Date32, String))') IN ([toDateTime('2020-01-01 00:00:00')]);
SELECT CAST(tuple(toDate('2020-01-01')), 'Tuple(Variant(Date, String))') IN (tuple(toDateTime('2020-01-01 12:00:00')));
SELECT CAST(tuple(toDate('2020-01-01')), 'Tuple(Variant(Date, String))') IN (tuple(toDateTime('2020-01-01 00:00:00')));
SELECT CAST(map(1, toDate('2020-01-01')), 'Map(UInt8, Variant(Date, String))') IN (map(1, toDateTime('2020-01-01 12:00:00')));
SELECT CAST(map(1, toDate('2020-01-01')), 'Map(UInt8, Variant(Date, String))') IN (map(1, toDateTime('2020-01-01 00:00:00')));
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN (CAST([toDateTime('2020-01-01 12:00:00')], 'Array(Dynamic)'));
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))') IN (CAST([toDateTime('2020-01-01 00:00:00')], 'Array(Dynamic)'));

DROP TABLE IF EXISTS t_nested_variant_date;
CREATE TABLE t_nested_variant_date (a Array(Variant(Date, String))) ENGINE = Memory;
INSERT INTO t_nested_variant_date SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, String))');
SELECT count() FROM t_nested_variant_date WHERE a IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT count() FROM t_nested_variant_date WHERE a NOT IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT count() FROM t_nested_variant_date WHERE a IN ([toDateTime('2020-01-01 00:00:00')]);
DROP TABLE t_nested_variant_date;
