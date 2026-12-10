-- A `JSON` member converted to a `Variant` whose `String` alternative is accompanied by a compound alternative
-- that cannot hold a `JSON` object (`Array(UInt8)`, `Tuple(UInt8)`) is rendered as `JSON` text, as for a plain
-- `String` target, instead of being rebuilt from its `Field`, which turns the date path into a number.
SET allow_suspicious_variant_types = 1, session_timezone = 'UTC';

SELECT
    ['{"d":"2020-01-01"}'::Variant(String, Array(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]),
    ['{"d":18262}'::Variant(String, Array(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]);
SELECT
    ['{"d":"2020-01-01"}'::Variant(String, Tuple(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]),
    ['{"d":18262}'::Variant(String, Tuple(UInt8))] IN ([CAST('{"d":"2020-01-01"}', 'JSON')]);

SELECT * FROM values('x Array(Variant(String, Array(UInt8)))', [CAST('{"d":"2020-01-01"}', 'JSON')]);
SELECT * FROM values('x Array(Variant(String, Tuple(UInt8)))', [CAST('{"d":"2020-01-01"}', 'JSON')]);

-- `values` and `INSERT ... VALUES` keep the time of day of a `DateTime` member converted to
-- `Variant(Date, DateTime64(3))`: it takes the `DateTime64(3)` alternative, also at midnight.
SELECT x, variantType(x[1]) FROM values('x Array(Variant(Date, DateTime64(3)))', [toDateTime('2020-01-01 12:00:00')]);
SELECT x, variantType(x[1]) FROM values('x Array(Variant(Date, DateTime64(3)))', [toDateTime('2020-01-01 00:00:00')]);

DROP TABLE IF EXISTS t_variant_datetime_values;
CREATE TABLE t_variant_datetime_values (x Array(Variant(Date, DateTime64(3)))) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_variant_datetime_values VALUES ([toDateTime('2020-01-01 12:00:00')]);
INSERT INTO t_variant_datetime_values VALUES ([toDateTime('2020-01-02 00:00:00')]);
SELECT x, variantType(x[1]) FROM t_variant_datetime_values ORDER BY toString(x);
DROP TABLE t_variant_datetime_values;
