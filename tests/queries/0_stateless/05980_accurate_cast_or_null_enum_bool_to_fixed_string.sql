-- An `Enum` name or a `Bool` text longer than N gives `NULL` (or the default) where a `String` does.
SELECT accurateCastOrNull(CAST(arrayJoin(['a', 'abc']), 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'FixedString(1)');
SELECT accurateCastOrNull(CAST(arrayJoin(['a', 'abc']), 'Enum16(\'a\' = 1, \'abc\' = 2)'), 'FixedString(1)');
SELECT accurateCastOrNull(CAST('abc', 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'FixedString(1)');
SELECT CAST(CAST(arrayJoin(['a', 'abc']), 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'Nullable(FixedString(1))');
SELECT accurateCastOrDefault(CAST(arrayJoin(['a', 'abc']), 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'FixedString(1)');
SELECT CAST(CAST(['a', 'abc'], 'Array(Enum8(\'a\' = 1, \'abc\' = 2))'), 'Array(Nullable(FixedString(1)))');
SELECT accurateCastOrNull(tuple(CAST('abc', 'Enum8(\'a\' = 1, \'abc\' = 2)')), 'Tuple(FixedString(1))');
SELECT CAST(CAST('abc', 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'LowCardinality(Nullable(FixedString(1)))');
SELECT accurateCastOrNull(arrayJoin([true, false]), 'FixedString(4)');
SELECT CAST(arrayJoin([true, false]), 'Nullable(FixedString(4))');

-- A `Variant` or `Dynamic` alternative whose default name does not fit still converts its values that fit.
SELECT accurateCastOrNull(CAST(CAST(arrayJoin(['a', 'abc']), 'Enum8(\'abc\' = 0, \'a\' = 1)'), 'Dynamic'), 'FixedString(1)');
SELECT accurateCastOrNull(CAST(CAST(arrayJoin(['a', 'abc']), 'Enum8(\'abc\' = 0, \'a\' = 1)'), 'Variant(Enum8(\'abc\' = 0, \'a\' = 1), Array(UInt8))'), 'FixedString(1)');
SELECT accurateCastOrNull(CAST(arrayJoin([true, false]), 'Dynamic'), 'FixedString(4)');

-- Without a `Nullable` result it is still an error.
SELECT CAST(CAST('abc', 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'FixedString(1)'); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT accurateCast(CAST('abc', 'Enum8(\'a\' = 1, \'abc\' = 2)'), 'Nullable(FixedString(1))'); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT accurateCast(true, 'Nullable(FixedString(1))'); -- { serverError TOO_LARGE_STRING_SIZE }

-- An `INSERT` into a `Nullable(FixedString)` column stores `NULL`, as for a `String`.
DROP TABLE IF EXISTS t_enum_to_fixed_string;
CREATE TABLE t_enum_to_fixed_string (f Nullable(FixedString(1))) ENGINE = Memory;
INSERT INTO t_enum_to_fixed_string SELECT CAST(arrayJoin(['a', 'abc']), 'Enum8(\'a\' = 1, \'abc\' = 2)');
SELECT f FROM t_enum_to_fixed_string ORDER BY f NULLS LAST;
DROP TABLE t_enum_to_fixed_string;
