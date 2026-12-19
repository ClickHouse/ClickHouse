-- A `DateTime` / `DateTime64` member with a time of day of a composite constant on the right-hand side of `IN` is
-- representable in a `Variant` member that has a `Date` alternative when another alternative holds it exactly:
-- `IN` must pick that alternative instead of rejecting the member or truncating it to the `Date`.

SET allow_suspicious_variant_types = 1, allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1;
SET session_timezone = 'UTC';

SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime64('2020-01-01 12:00:00', 6)]);
SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime64('2020-01-01 12:00:00.5', 6)]);
SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime('2020-01-01 14:00:00', 'Etc/GMT-2')]);
SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT CAST(tuple(toDateTime64('2020-01-01 12:00:00', 3)), 'Tuple(Variant(Date, DateTime64(3)))') IN (tuple(toDateTime('2020-01-01 12:00:00')));
SELECT CAST(map(1, toDateTime64('2020-01-01 12:00:00', 3)), 'Map(UInt8, Variant(Date, DateTime64(3)))') IN (map(1, toDateTime('2020-01-01 12:00:00')));
SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN (CAST([toDateTime('2020-01-01 12:00:00')], 'Array(Dynamic)'));

DROP TABLE IF EXISTS t_nested_variant_date_exact;
CREATE TABLE t_nested_variant_date_exact (a Array(Variant(Date, DateTime64(3)))) ENGINE = Memory;
INSERT INTO t_nested_variant_date_exact SELECT CAST([toDateTime64('2020-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))');
INSERT INTO t_nested_variant_date_exact SELECT CAST([toDate('2020-01-01')], 'Array(Variant(Date, DateTime64(3)))');
SELECT count() FROM t_nested_variant_date_exact WHERE a IN ([toDateTime('2020-01-01 12:00:00')]);
SELECT count() FROM t_nested_variant_date_exact WHERE a NOT IN ([toDateTime('2020-01-01 12:00:00')]);
DROP TABLE t_nested_variant_date_exact;
