-- A typed `Date32` constant converted to the `DateTime` alternative of a `Variant` must give a value that
-- the alternative's column can hold; an unrepresentable one skips the alternative instead of raising an exception.

SET allow_suspicious_variant_types = 1;
SET session_timezone = 'UTC';

SELECT CAST(['x'], 'Array(Variant(DateTime, String))') IN ([toDate32('2020-01-01')]);
SELECT CAST([toDateTime('2020-01-01 00:00:00')], 'Array(Variant(DateTime, String))') IN ([toDate32('2020-01-01')]);
SELECT CAST(tuple('x'), 'Tuple(Variant(DateTime, String))') IN (tuple(toDate32('2020-01-01')));
SELECT CAST(map('k', 'x'), 'Map(String, Variant(DateTime, String))') IN (map('k', toDate32('2020-01-01')));
SELECT CAST(tuple(toDateTime('2020-01-01 00:00:00')), 'Tuple(Variant(DateTime, String))') IN (tuple(toDate32('2020-01-01')));
SELECT CAST(map('k', toDateTime('2020-01-01 00:00:00')), 'Map(String, Variant(DateTime, String))') IN (map('k', toDate32('2020-01-01')));
SELECT CAST(['x'], 'Array(Variant(DateTime, String))') IN ([toDate32('2020-01-01')::Dynamic]);

DROP TABLE IF EXISTS t_variant_date32;
CREATE TABLE t_variant_date32 (a Array(Variant(DateTime, String))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_variant_date32 VALUES ([toDate32('2020-01-01')]);
SELECT a, variantType(a[1]) FROM t_variant_date32;
DROP TABLE t_variant_date32;

-- A `Date32` before 1970 is not representable as `DateTime`, so the `DateTime` alternative is skipped.
SELECT CAST(['x'], 'Array(Variant(DateTime, String))') IN ([toDate32('1960-01-01')]);
