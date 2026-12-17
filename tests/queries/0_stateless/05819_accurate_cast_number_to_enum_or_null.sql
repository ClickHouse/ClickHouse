-- A number that is not a value of the target `Enum` gives NULL in `accurateCastOrNull` and the default in `accurateCastOrDefault`.

SELECT accurateCastOrNull(toUInt8(1), 'Enum8(\'a\' = 1)'), accurateCastOrNull(toUInt8(2), 'Enum8(\'a\' = 1)');
SELECT accurateCastOrNull(toInt16(300), 'Enum16(\'a\' = 1)'), accurateCastOrNull(toInt16(300), 'Enum8(\'a\' = 1)');
SELECT accurateCastOrNull(toInt64(-1), 'Enum16(\'a\' = -1)'), accurateCastOrNull(toUInt64(65535), 'Enum16(\'a\' = -1)');
SELECT accurateCastOrNull(toFloat64(1), 'Enum8(\'a\' = 1)'), accurateCastOrNull(toFloat64(2), 'Enum8(\'a\' = 1)');
SELECT accurateCastOrNull(toFloat64(1.5), 'Enum8(\'a\' = 1)'), accurateCastOrNull(nan, 'Enum8(\'a\' = 0)'), accurateCastOrNull(toFloat32(inf), 'Enum16(\'a\' = 0)');
SELECT accurateCastOrNull(tuple(materialize(toUInt8(2))), 'Tuple(Enum8(\'a\' = 1))');
SELECT accurateCastOrNull(tuple(materialize(toUInt8(1))), 'Tuple(Enum8(\'a\' = 1))');

SELECT number, accurateCastOrNull(number, 'Enum8(\'a\' = 1, \'b\' = 3)') FROM numbers(5);
SELECT number, accurateCastOrNull(number, 'Nullable(Enum16(\'a\' = 1, \'b\' = 3))') FROM numbers(5);
SELECT x, accurateCastOrNull(x, 'Enum8(\'a\' = 1)') FROM (SELECT arrayJoin([1, NULL, 2]::Array(Nullable(UInt8))) AS x);

SELECT accurateCastOrDefault(toUInt8(2), 'Enum8(\'a\' = 1, \'b\' = 2)'), accurateCastOrDefault(toUInt8(3), 'Enum8(\'a\' = 1, \'b\' = 2)');
SELECT accurateCastOrDefault(toInt16(300), 'Enum16(\'a\' = 1)', 'a'::Enum16('a' = 1));

SELECT accurateCast(toUInt8(2), 'Enum8(\'a\' = 1)'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(toUInt8(2), 'Enum8(\'a\' = 1)'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT CAST(toInt16(300), 'Enum8(\'a\' = 1)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(materialize(nan), 'Enum8(\'a\' = 0)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(materialize(nan), 'Enum16(\'a\' = 0)'); -- { serverError CANNOT_CONVERT_TYPE }

-- Array and map elements cannot hold NULL, so they convert strictly.
SET enable_nullable_tuple_type = 1;
SELECT accurateCastOrNull(tuple(materialize([toUInt8(1)])), 'Nullable(Tuple(Array(Enum8(\'a\' = 1))))');
SELECT accurateCastOrNull(tuple(materialize(map('k', toUInt8(1)))), 'Nullable(Tuple(Map(String, Enum8(\'a\' = 1))))');
SELECT accurateCastOrNull(tuple(materialize([toUInt8(2)])), 'Nullable(Tuple(Array(Enum8(\'a\' = 1))))'); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT accurateCastOrNull(tuple(materialize(toUInt8(2))), 'Nullable(Tuple(Enum8(\'a\' = 1)))');
SELECT accurateCastOrNull(tuple(materialize(toUInt8(1))), 'Nullable(Tuple(Enum8(\'a\' = 1)))');

-- Both accurate modes reject a fractional number, `CAST` truncates it.
SELECT accurateCast(materialize(toFloat64(1.5)), 'Enum8(\'a\' = 1)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(materialize(toFloat32(1.5)), 'Enum16(\'a\' = 1)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(tuple(materialize([toFloat64(1.5)])), 'Nullable(Tuple(Array(Enum8(\'a\' = 1))))'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(tuple(materialize(map('k', toFloat64(1.5)))), 'Nullable(Tuple(Map(String, Enum8(\'a\' = 1))))'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(materialize(toFloat64(1)), 'Enum8(\'a\' = 1)'), CAST(materialize(toFloat64(1.5)), 'Enum8(\'a\' = 1)');

-- With `check_conversion_from_numbers_to_enum = 0`, `accurateCastOrNull` still checks the range.
SELECT accurateCastOrNull(materialize(toUInt16(257)), 'Enum8(\'a\' = 1)') SETTINGS check_conversion_from_numbers_to_enum = 0;

-- A number that is not a value of the `Enum` key of a set is not a member.
SELECT materialize(toUInt16(257)) IN (SELECT CAST('a', 'Enum8(\'a\' = 1)')), materialize(toUInt16(1)) IN (SELECT CAST('a', 'Enum8(\'a\' = 1)'));
SELECT tuple(materialize(toUInt16(257))) IN (SELECT tuple(CAST('a', 'Enum8(\'a\' = 1)'))), tuple(materialize(toUInt16(1))) IN (SELECT tuple(CAST('a', 'Enum8(\'a\' = 1)')));
SELECT materialize(toFloat64(1.5)) IN (SELECT CAST('a', 'Enum8(\'a\' = 1)')), materialize(nan) IN (SELECT CAST('a', 'Enum16(\'a\' = 1)'));

-- Array and map keys of a set convert with `accurateCast`, so a number that does not fit throws like it does for numeric keys.
SELECT materialize([toUInt16(2)]) IN (SELECT [CAST('a', 'Enum8(\'a\' = 1)')]), materialize([toUInt16(1)]) IN (SELECT [CAST('a', 'Enum8(\'a\' = 1)')]);
SELECT materialize(map('k', toUInt16(2))) IN (SELECT map('k', CAST('a', 'Enum8(\'a\' = 1)'))), materialize(map('k', toUInt16(1))) IN (SELECT map('k', CAST('a', 'Enum8(\'a\' = 1)')));
SELECT materialize([toUInt16(257)]) IN (SELECT [CAST('a', 'Enum8(\'a\' = 1)')]); -- { serverError CANNOT_CONVERT_TYPE }
SELECT materialize([1.5]) IN (SELECT [CAST('a', 'Enum8(\'a\' = 1)')]); -- { serverError CANNOT_CONVERT_TYPE }
SELECT materialize(map('k', toUInt16(257))) IN (SELECT map('k', CAST('a', 'Enum8(\'a\' = 1)'))); -- { serverError CANNOT_CONVERT_TYPE }
SELECT tuple(materialize([toUInt16(257)])) IN (SELECT tuple([CAST('a', 'Enum8(\'a\' = 1)')])); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(materialize(toUInt16(257)), 'Enum8(\'a\' = 1)') SETTINGS check_conversion_from_numbers_to_enum = 0; -- { serverError CANNOT_CONVERT_TYPE }

-- With `check_conversion_from_numbers_to_enum = 0`, a set key can hold a value that is not in the `Enum`, and a number with that value is a member.
SELECT materialize(toUInt8(2)) IN (SELECT CAST(materialize(toUInt8(2)), 'Enum8(\'a\' = 1)')), materialize(toUInt8(2)) NOT IN (SELECT CAST(materialize(toUInt8(2)), 'Enum8(\'a\' = 1)')) SETTINGS check_conversion_from_numbers_to_enum = 0;
SELECT materialize(toUInt16(2)) IN (SELECT CAST(materialize(toUInt8(2)), 'Enum16(\'a\' = 1)')) SETTINGS check_conversion_from_numbers_to_enum = 0;
SELECT tuple(materialize(toUInt8(2))) IN (SELECT tuple(CAST(materialize(toUInt8(2)), 'Enum8(\'a\' = 1)'))) SETTINGS check_conversion_from_numbers_to_enum = 0;

-- An accurate cast checks an Enum value like the number it stores.
SELECT accurateCastOrNull(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1, \'x\' = 44)'), accurateCastOrNull(materialize(CAST('a', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1, \'x\' = 44)');
SELECT accurateCastOrNull(materialize(CAST('b', 'Enum8(\'a\' = 1, \'b\' = 2)')), 'Enum8(\'a\' = 1)'), accurateCastOrNull(materialize(CAST('b', 'Enum8(\'a\' = 1, \'b\' = 2)')), 'Enum16(\'a\' = 1)');
SELECT accurateCastOrNull(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)'), 'Enum8(\'a\' = 1, \'x\' = 44)');
SELECT accurateCastOrDefault(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1, \'x\' = 44)'), accurateCastOrDefault(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1, \'x\' = 44, \'d\' = 5)', CAST('d', 'Enum8(\'a\' = 1, \'x\' = 44, \'d\' = 5)'));
SELECT x, accurateCastOrNull(x, 'Enum8(\'a\' = 1, \'x\' = 44)') FROM (SELECT arrayJoin(['a', NULL, 'c', 'x', 'b']::Array(Nullable(Enum16('a' = 1, 'b' = 2, 'x' = 44, 'c' = 300)))) AS x);
SELECT accurateCastOrNull(tuple(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)'))), 'Tuple(Enum8(\'a\' = 1, \'x\' = 44))'), accurateCastOrNull(tuple(materialize(toInt16(300))), 'Tuple(Enum8(\'a\' = 1, \'x\' = 44))');
SELECT accurateCastOrNull(CAST(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Variant(Enum16(\'a\' = 1, \'c\' = 300), UInt64)'), 'Enum8(\'a\' = 1, \'x\' = 44)');
SELECT accurateCastOrNull(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1)') SETTINGS check_conversion_from_numbers_to_enum = 0;
-- controls: a value that fits converts in both directions
SELECT accurateCast(materialize(CAST('x', 'Enum16(\'x\' = 44, \'c\' = 300)')), 'Enum8(\'x\' = 44)'), accurateCast(materialize(CAST('a', 'Enum8(\'a\' = -5)')), 'Enum16(\'a\' = -5)');
SELECT accurateCast(materialize(CAST('c', 'Enum16(\'a\' = 1, \'c\' = 300)')), 'Enum8(\'a\' = 1, \'x\' = 44)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT toInt8(accurateCast(materialize(CAST('b', 'Enum8(\'a\' = 1, \'b\' = 2)')), 'Enum8(\'a\' = 1)')); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT materialize(CAST('c', 'Enum16(\'x\' = 44, \'c\' = 300)')) IN (SELECT CAST('x', 'Enum8(\'x\' = 44)')), materialize(CAST('x', 'Enum16(\'x\' = 44, \'c\' = 300)')) IN (SELECT CAST('x', 'Enum8(\'x\' = 44)'));
SELECT tuple(materialize(CAST('c', 'Enum16(\'x\' = 44, \'c\' = 300)'))) IN (SELECT tuple(CAST('x', 'Enum8(\'x\' = 44)'))), materialize(CAST('c', 'Nullable(Enum16(\'x\' = 44, \'c\' = 300))')) IN (SELECT CAST('x', 'Enum8(\'x\' = 44)'));
SELECT [materialize(CAST('x', 'Enum16(\'x\' = 44, \'c\' = 300)'))] IN (SELECT [CAST('x', 'Enum8(\'x\' = 44)')]);
SELECT [materialize(CAST('c', 'Enum16(\'x\' = 44, \'c\' = 300)'))] IN (SELECT [CAST('x', 'Enum8(\'x\' = 44)')]); -- { serverError CANNOT_CONVERT_TYPE }
DROP TABLE IF EXISTS t_enum16_in_enum8;
CREATE TABLE t_enum16_in_enum8 (e Enum16('x' = 44, 'c' = 300)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_enum16_in_enum8 VALUES ('x'), ('c');
SELECT count() FROM t_enum16_in_enum8 WHERE e IN (SELECT CAST('x', 'Enum8(\'x\' = 44)'));
DROP TABLE t_enum16_in_enum8;
