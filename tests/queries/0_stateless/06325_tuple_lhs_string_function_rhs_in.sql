-- A tuple LHS with a scalar String function RHS compares the canonical text of the tuple
-- with the string, matching `IN (SELECT <String>)` and ignoring output presentation settings.

SELECT (1, 2) IN (materialize(rhs)), (1, 2) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs);
SELECT (1, 2) NOT IN (materialize(rhs)), (1, 2) NOT IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs);
SELECT (1, 2) IN (materialize(rhs)), (1, 2) IN (SELECT '(1, 2)') FROM (SELECT materialize('(1, 2)') AS rhs);
SELECT (1, 2) IN (materialize(rhs)), (1, 2) IN (SELECT 'not a tuple') FROM (SELECT materialize('not a tuple') AS rhs);
SELECT (1, 2) IN (concat('(', materialize('1,2'), ')'));
SELECT ('a', 'b') IN (lower(rhs)) FROM (SELECT materialize('(''A'',''B'')') AS rhs);
SELECT (x, y) IN (materialize(rhs)), (x, y) IN (SELECT '(1,2)') FROM (SELECT 1 AS x, 2 AS y, materialize('(1,2)') AS rhs);
SELECT (1, NULL) IN (materialize(rhs)), (1, NULL) IN (SELECT '(1,NULL)') FROM (SELECT materialize('(1,NULL)') AS rhs);
SELECT (toNullable(1), 2) IN (materialize(rhs)), toTypeName((toNullable(1), 2) IN (materialize(rhs))) FROM (SELECT materialize('(1,2)') AS rhs);

-- Nullable and LowCardinality String RHS
SELECT (1, 2) IN (materialize(rhs)), (1, 2) NOT IN (materialize(rhs)) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, 2) IN (materialize(rhs)), (1, 2) IN (SELECT CAST('(1,2)' AS Nullable(String))) FROM (SELECT materialize(CAST('(1,2)' AS Nullable(String))) AS rhs);
SELECT nullIn((1, 2), materialize(rhs)), notNullIn((1, 2), materialize(rhs)) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs);
SELECT (1, 2) IN (materialize(rhs)), (1, 2) NOT IN (materialize(rhs)) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS transform_null_in = 1;
SELECT (1, 2) IN (materialize(rhs)), (1, 2) IN (SELECT toLowCardinality('(1,2)')) FROM (SELECT materialize(toLowCardinality('(1,2)')) AS rhs);
SELECT (1, 2) IN (materialize(rhs)) FROM (SELECT materialize(toLowCardinality(CAST(NULL AS Nullable(String)))) AS rhs);

-- Presentation settings must not affect membership (parity with Set::castToKeyType)
SELECT (toFloat64(1.234), 1) IN (materialize(rhs)), (toFloat64(1.234), 1) IN (SELECT '(1.23,1)') FROM (SELECT materialize('(1.23,1)') AS rhs) SETTINGS output_format_float_precision = 2;
SELECT (toFloat64(1.234), 1) IN (materialize(rhs)), (toFloat64(1.234), 1) IN (SELECT '(1.234,1)') FROM (SELECT materialize('(1.234,1)') AS rhs) SETTINGS output_format_float_precision = 2;
SELECT (toDateTime(1700000000, 'UTC'), 1) IN (materialize(rhs)), (toDateTime(1700000000, 'UTC'), 1) IN (SELECT '(1700000000,1)') FROM (SELECT materialize('(1700000000,1)') AS rhs) SETTINGS date_time_output_format = 'unix_timestamp';
SELECT (toDateTime(1700000000, 'UTC'), 1) IN (materialize(rhs)), (toDateTime(1700000000, 'UTC'), 1) IN (SELECT '(''2023-11-14 22:13:20'',1)') FROM (SELECT materialize('(''2023-11-14 22:13:20'',1)') AS rhs) SETTINGS date_time_output_format = 'unix_timestamp';
SELECT (toDecimal32(1.5, 2), 1) IN (materialize(rhs)), (toDecimal32(1.5, 2), 1) IN (SELECT '(1.50,1)') FROM (SELECT materialize('(1.50,1)') AS rhs) SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT (toFixedString('a', 3), 1) IN (materialize(rhs)), (toFixedString('a', 3), 1) IN (SELECT '(''a'',1)') FROM (SELECT materialize('(''a'',1)') AS rhs) SETTINGS output_format_trim_fixed_string = 1;
SELECT (true, 1) IN (materialize(rhs)), (true, 1) IN (SELECT '(YES,1)') FROM (SELECT materialize('(YES,1)') AS rhs) SETTINGS bool_true_representation = 'YES';
SELECT (toDateTime64('2023-11-14 22:13:20.500000', 6, 'UTC'), 1) IN (materialize(rhs)), (toDateTime64('2023-11-14 22:13:20.500000', 6, 'UTC'), 1) IN (SELECT '(''2023-11-14 22:13:20.500'',1)') FROM (SELECT materialize('(''2023-11-14 22:13:20.500'',1)') AS rhs) SETTINGS date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands = 1;
SELECT (1, 2) IN (materialize(rhs)), toTypeName((1, 2) IN (materialize(rhs))) FROM (SELECT materialize('(1,2)') AS rhs) SETTINGS cast_keep_nullable = 1;

-- Nullable(Tuple) LHS
SELECT CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (materialize(rhs)), CAST((1, 2) AS Nullable(Tuple(UInt8, UInt8))) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs) SETTINGS enable_nullable_tuple_type = 1;
SELECT CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (materialize(rhs)), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (SELECT '(1,2)') FROM (SELECT materialize('(1,2)') AS rhs) SETTINGS enable_nullable_tuple_type = 1;
SELECT CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (materialize(rhs)), CAST(NULL AS Nullable(Tuple(UInt8, UInt8))) IN (SELECT CAST(NULL AS Nullable(String))) FROM (SELECT materialize(CAST(NULL AS Nullable(String))) AS rhs) SETTINGS enable_nullable_tuple_type = 1, transform_null_in = 1;

-- Non-String RHS still behaves as before
SELECT (1, 2) IN (materialize(NULL));
SELECT (1, 2) IN (materialize(42)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT (1, 2) IN (materialize(toFixedString('(1,2)', 5))); -- { serverError NO_COMMON_TYPE }
