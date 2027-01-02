-- A nested `DateTime` / `DateTime64` member of a constant on the right-hand side of `IN` whose raw seconds fit the
-- storage of an earlier `Date` alternative (a timestamp near the epoch) must still pick the exact `DateTime64`
-- alternative of `Variant(Date, DateTime64(3))`, instead of being truncated to the day of the `Date` alternative.

SET allow_suspicious_variant_types = 1, allow_experimental_variant_type = 1, allow_experimental_dynamic_type = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS t_variant_early_epoch;
CREATE TABLE t_variant_early_epoch (k String, v Array(Variant(Date, DateTime64(3)))) ENGINE = Memory;
INSERT INTO t_variant_early_epoch SELECT 'date', CAST([toDate('1970-01-01')], 'Array(Variant(Date, DateTime64(3)))');
INSERT INTO t_variant_early_epoch SELECT 'noon', CAST([toDateTime64('1970-01-01 12:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))');
INSERT INTO t_variant_early_epoch SELECT 'midnight', CAST([toDateTime64('1970-01-01 00:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))');

SELECT 'noon';
SELECT k, v IN ([toDateTime('1970-01-01 12:00:00', 'UTC')]), v NOT IN ([toDateTime('1970-01-01 12:00:00', 'UTC')]) FROM t_variant_early_epoch ORDER BY k;
SELECT 'noon DateTime64';
SELECT k, v IN ([toDateTime64('1970-01-01 12:00:00', 3, 'UTC')]) FROM t_variant_early_epoch ORDER BY k;
SELECT 'midnight';
SELECT k, v IN ([toDateTime('1970-01-01 00:00:00', 'UTC')]) FROM t_variant_early_epoch ORDER BY k;
SELECT 'noon Dynamic';
SELECT k, v IN (CAST([toDateTime('1970-01-01 12:00:00', 'UTC')], 'Array(Dynamic)')) FROM t_variant_early_epoch ORDER BY k;

SELECT 'tuple and map';
SELECT CAST(tuple(toDate('1970-01-01')), 'Tuple(Variant(Date, DateTime64(3)))') IN (tuple(toDateTime('1970-01-01 12:00:00', 'UTC')));
SELECT CAST(tuple(toDateTime64('1970-01-01 12:00:00', 3)), 'Tuple(Variant(Date, DateTime64(3)))') IN (tuple(toDateTime('1970-01-01 12:00:00', 'UTC')));
SELECT CAST(map(1, toDate('1970-01-01')), 'Map(UInt8, Variant(Date, DateTime64(3)))') IN (map(1, toDateTime('1970-01-01 12:00:00', 'UTC')));
SELECT CAST(map(1, toDateTime64('1970-01-01 12:00:00', 3)), 'Map(UInt8, Variant(Date, DateTime64(3)))') IN (map(1, toDateTime('1970-01-01 12:00:00', 'UTC')));

DROP TABLE t_variant_early_epoch;
