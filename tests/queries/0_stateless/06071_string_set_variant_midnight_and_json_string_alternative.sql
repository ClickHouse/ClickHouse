-- A midnight `DateTime` member converted to a `Variant` with both a `Date` and a `DateTime64` alternative must
-- take the `DateTime64` alternative, as `CAST` stores it, not the earlier `Date` one.
SET allow_suspicious_variant_types = 1, session_timezone = 'UTC';

SELECT CAST([toDateTime64('2020-01-01 00:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime('2020-01-01 00:00:00')]);
SELECT CAST([toDateTime64('2020-01-01 00:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') NOT IN ([toDateTime('2020-01-01 00:00:00')]);
SELECT CAST((toDateTime64('2020-01-01 00:00:00', 3), 1), 'Tuple(Variant(Date, DateTime64(3)), UInt8)') IN ((toDateTime('2020-01-01 00:00:00'), 1));
SELECT CAST(map(1, toDateTime64('2020-01-01 00:00:00', 3)), 'Map(UInt8, Variant(Date, DateTime64(3)))') IN (map(1, toDateTime('2020-01-01 00:00:00')));
SELECT CAST([toDateTime64('2020-01-01 00:00:00', 3)], 'Array(Variant(Date, DateTime64(3)))') IN ([toDateTime('2020-01-01 00:00:00')::Dynamic]);

DROP TABLE IF EXISTS t_variant_midnight;
CREATE TABLE t_variant_midnight (x Array(Variant(Date, DateTime64(3)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_variant_midnight SELECT [toDateTime64('2020-01-01 00:00:00', 3)];
SELECT countIf(x IN ([toDateTime('2020-01-01 00:00:00')])), countIf(x NOT IN ([toDateTime('2020-01-01 00:00:00')])) FROM t_variant_midnight;
DROP TABLE t_variant_midnight;

-- A `JSON` member converted to the `String` alternative of a `Variant` is rendered as `JSON` text, as it is for a
-- plain `String` target, instead of being rebuilt from its `Field`, which turns the date path into a number.
SELECT
    ['{"d":"2020-01-01"}'] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]),
    ['{"d":"2020-01-01"}'::Variant(String, UInt8)] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]),
    ['{"d":18262}'::Variant(String, UInt8)] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]);

SELECT * FROM values('x Array(Variant(String, UInt8))', [CAST('{"d":"2020-01-01"}', 'JSON')]);
SELECT * FROM values('x Array(Variant(String, UInt8))', [CAST('{"d":"2020-01-01"}', 'JSON')::Dynamic]);
SELECT * FROM values('x Variant(String, UInt8)', CAST('{"d":"2020-01-01"}', 'JSON'));
