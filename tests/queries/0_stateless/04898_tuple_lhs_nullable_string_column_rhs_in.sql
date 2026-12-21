-- A tuple LHS with a string column RHS compares the text of the tuple with the string, like
-- `IN (SELECT <string>)`. A NULL of a nullable string column is not a member; it used to fail
-- with CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN.

-- { echoOn }

SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT CAST(NULL AS Nullable(String)) AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT nullIn((1, 2), rhs), notNullIn((1, 2), rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) NOT IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS transform_null_in = 1;
SELECT (1, 2) IN (rhs) FROM (SELECT materialize(toLowCardinality(CAST(NULL AS Nullable(String)))) AS rhs);
SELECT (x, y) IN (rhs) FROM (SELECT 1 AS x, 2 AS y, materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (toNullable(1), 2) IN (rhs), toTypeName((toNullable(1), 2) IN (rhs)) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);

-- The column gives the answer of the subquery for the same value.
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT '(1, 2)') FROM (SELECT materialize('(1, 2)') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT 'not a tuple') FROM (SELECT materialize('not a tuple') AS rhs);
SELECT (1, 2) IN (rhs), (1, 2) IN (SELECT CAST(NULL AS Nullable(String))) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, NULL) IN (rhs), (1, NULL) IN (SELECT '(1,NULL)') FROM (SELECT materialize('(1,NULL)') AS rhs);
SELECT ('a', 'b') IN (rhs), ('a', 'b') IN (SELECT '(''a'',''b'')') FROM (SELECT materialize(CAST('(''a'',''b'')' AS Nullable(String))) AS rhs);

-- NULL and other values mix per row within one column.
SELECT rhs, (1, 2) IN (rhs), (1, 2) NOT IN (rhs), nullIn((1, 2), rhs), notNullIn((1, 2), rhs)
FROM (SELECT arrayJoin([CAST(NULL AS Nullable(String)), '(1,2)', '(9,9)', 'not a tuple']) AS rhs) ORDER BY rhs;

-- A Nullable tuple LHS keeps its NULL result for a NULL value.
SELECT CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (rhs), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (rhs) FROM (SELECT materialize('(1,2)') AS rhs) SETTINGS enable_nullable_tuple_type = 1;
SELECT CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (rhs), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (rhs) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS enable_nullable_tuple_type = 1;

-- The output format settings do not change the text of the tuple, as in the set.
SELECT (1.234, 1) IN (rhs), (1.234, 1) IN (SELECT '(1.23,1)') FROM (SELECT materialize('(1.23,1)') AS rhs) SETTINGS output_format_float_precision = 2;
SELECT (1.234, 1) IN (rhs), (1.234, 1) IN (SELECT '(1.234,1)') FROM (SELECT materialize('(1.234,1)') AS rhs) SETTINGS output_format_float_precision = 2;
SELECT (toDecimal32(1.5, 3), 1) IN (rhs), (toDecimal32(1.5, 3), 1) IN (SELECT '(1.5,1)') FROM (SELECT materialize('(1.5,1)') AS rhs) SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT (toDateTime('2020-01-01 00:00:00', 'UTC'), 1) IN (rhs), (toDateTime('2020-01-01 00:00:00', 'UTC'), 1) IN (SELECT '(''2020-01-01 00:00:00'',1)') FROM (SELECT materialize('(''2020-01-01 00:00:00'',1)') AS rhs) SETTINGS date_time_output_format = 'iso';
SELECT (toFixedString('a', 3), 1) IN (rhs), (toFixedString('a', 3), 1) IN (SELECT '(''a'',1)') FROM (SELECT materialize('(''a'',1)') AS rhs) SETTINGS output_format_trim_fixed_string = 1;
SELECT (x, 1) IN (rhs) FROM (SELECT 1.234 AS x, materialize('(1.234,1)') AS rhs) SETTINGS output_format_float_precision = 2;
SELECT (1.234, 1) IN (rhs) FROM remote('127.0.0.{1,2}', view(SELECT materialize('(1.234,1)') AS rhs)) SETTINGS output_format_float_precision = 2;
SELECT (x, 1) IN (a), (x, 1) IN (b) FROM remote('127.0.0.{1,2}', view(SELECT 1.234 AS x, materialize('(1.234,1)') AS a, materialize('(1.23,1)') AS b)) SETTINGS output_format_float_precision = 2;

-- A lambda named `concat` in the query does not change the comparison.
WITH (a, b) -> '(1,2)' AS concat SELECT (9, 9) IN (rhs), (9, 9) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs);
WITH (a, b) -> 'bogus' AS concat SELECT (x, 2) IN (rhs), (x, 2) IN (SELECT '(1,2)') FROM (SELECT 1 AS x, materialize('(1,2)') AS rhs);
WITH (a, b) -> '(1,2)' AS concat SELECT (x, 9) IN (rhs) FROM remote('127.0.0.{1,2}', view(SELECT 9 AS x, materialize('(1,2)') AS rhs));
