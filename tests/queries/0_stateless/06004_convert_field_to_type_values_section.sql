-- Random settings limits: send_table_structure_on_insert_with_inline_data=(1, 1)

-- `convertFieldToTypeImpl` (src/Interpreters/convertFieldToType.cpp) converts a constant of a
-- VALUES or IN section to the type of the target column. Its stated contract - the comments above
-- `seconds_to_date`, `seconds_to_datetime` and `transpose_bits` - is that this Field path must
-- produce the same value as the column path (CAST / INSERT SELECT) of the same constant, under
-- every `date_time_overflow_behavior` (documented in
-- docs/en/operations/settings/settings-formats.md). Each query below prints the Field-path value
-- next to the column-path value of the same constant, so the two cannot drift apart unnoticed.
-- One pre-existing disagreement of the two paths is deliberately left unasserted here and is
-- tracked by https://github.com/ClickHouse/ClickHouse/issues/136031 (an integer array is refused
-- by `convert_array_to_qbit` for a floating QBit target); see the comment at the QBit cases below.

-- Inline VALUES data is parsed by the client, so the Field path runs there and its exceptions are
-- client ones. Asynchronous inserts and `send_table_structure_on_insert_with_inline_data = 0` both
-- hand that parsing to the server instead; pin both, the latter through the limit above because the
-- client decides it before the session starts (same as 05026_time64_values_date_overflow_behavior).
SET async_insert = 0;
SET session_timezone = 'UTC'; -- randomized; the Time and Time64 branches read the session time zone
SET input_format_values_deduce_templates_of_expressions = 0; -- send VALUES through the Field path
SET allow_experimental_qbit_type = 1;

SELECT '-- Time -> Date and Time -> DateTime, date_time_overflow_behavior = throw';
SET date_time_overflow_behavior = 'throw';
CREATE TABLE d_throw (s String, x Date) ENGINE = Memory;
CREATE TABLE dt_throw (s String, x DateTime('UTC')) ENGINE = Memory;
INSERT INTO d_throw VALUES ('24:00:00', CAST('24:00:00' AS Time)), ('48:00:00', CAST('48:00:00' AS Time));
INSERT INTO dt_throw VALUES ('12:00:00', CAST('12:00:00' AS Time)), ('48:00:00', CAST('48:00:00' AS Time));
SELECT s, x, CAST(CAST(s AS Time) AS Date) AS column_path FROM d_throw ORDER BY s;
SELECT s, x, CAST(CAST(s AS Time) AS DateTime('UTC')) AS column_path FROM dt_throw ORDER BY s;
-- A negative Time is before the epoch, so it is out of the range of both targets.
INSERT INTO d_throw VALUES ('-01:00:00', CAST('-01:00:00' AS Time)); -- { clientError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT CAST(CAST('-01:00:00' AS Time) AS Date); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO dt_throw VALUES ('-01:00:00', CAST('-01:00:00' AS Time)); -- { clientError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT CAST(CAST('-01:00:00' AS Time) AS DateTime('UTC')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

SELECT '-- Time -> Date and Time -> DateTime, date_time_overflow_behavior = saturate';
SET date_time_overflow_behavior = 'saturate';
CREATE TABLE d_sat (s String, x Date) ENGINE = Memory;
CREATE TABLE dt_sat (s String, x DateTime('UTC')) ENGINE = Memory;
INSERT INTO d_sat VALUES ('-01:00:00', CAST('-01:00:00' AS Time)), ('999:59:59', CAST('999:59:59' AS Time));
INSERT INTO dt_sat VALUES ('-01:00:00', CAST('-01:00:00' AS Time)), ('999:59:59', CAST('999:59:59' AS Time));
SELECT s, x, CAST(CAST(s AS Time) AS Date) AS column_path FROM d_sat ORDER BY s;
SELECT s, x, CAST(CAST(s AS Time) AS DateTime('UTC')) AS column_path FROM dt_sat ORDER BY s;

SELECT '-- strict IN: a DateTime64 bound outside the target range equals no stored value';
-- Date covers 1970-01-01 .. 2149-06-06, so a bound in 2200 can match nothing and the set stays empty.
-- The left operand is the date the bound would wrap to if the strict range check were dropped:
-- 2200-01-01 is day 84006, and 84006 - 65536 = 18470 = 2020-07-27. So this must answer 0.
SELECT toDate('2020-07-27') IN (CAST('2200-01-01 00:00:00' AS DateTime64(0, 'UTC')));

SELECT '-- QBit(Int8, 4) from an array constant: an element wraps exactly like toInt8';
CREATE TABLE q8 (s String, v QBit(Int8, 4)) ENGINE = Memory;
INSERT INTO q8 VALUES ('a Float64 elements', [1.5, -2.5, 3, 4]), ('b Int64 elements', CAST([1, -2, 3, 300] AS Array(Int16))), ('c UInt64 elements', CAST([1, 2, 3, 200] AS Array(UInt8)));
INSERT INTO q8 SELECT 'd column path of b', CAST([1, -2, 3, 300] AS Array(Int8));
INSERT INTO q8 SELECT 'e column path of c', CAST([1, 2, 3, 200] AS Array(Int8));
SELECT s, v FROM q8 ORDER BY s;
SELECT 'toInt8', toInt8(1.5), toInt8(-2.5), toInt8(300), toInt8(200);

SELECT '-- QBit(BFloat16 / Float32 / Float64, 4) from an array constant';
-- The element check of the Field path looks at the Field type, not at the declared element type of
-- the array: a BFloat16 or a Float32 array constant yields Float64 Fields and is accepted too.
CREATE TABLE q16 (s String, v QBit(BFloat16, 4)) ENGINE = Memory;
CREATE TABLE q32 (s String, v QBit(Float32, 4)) ENGINE = Memory;
CREATE TABLE q64 (s String, v QBit(Float64, 4)) ENGINE = Memory;
INSERT INTO q16 VALUES ('a values', CAST([1.5, 2.5, 3.5, 4.5] AS Array(BFloat16)));
INSERT INTO q16 SELECT 'b column path', CAST([1.5, 2.5, 3.5, 4.5] AS Array(BFloat16));
INSERT INTO q32 VALUES ('a values', CAST([1.5, 2.5, 3.5, 4.5] AS Array(Float32)));
INSERT INTO q32 SELECT 'b column path', CAST([1.5, 2.5, 3.5, 4.5] AS Array(Float32));
INSERT INTO q64 VALUES ('a values', CAST([1.5, 2.5, 3.5, 4.5] AS Array(Float64)));
INSERT INTO q64 SELECT 'b column path', CAST([1.5, 2.5, 3.5, 4.5] AS Array(Float64));
-- An integer array is a valid source for a floating QBit: "Any numeric element type is converted
-- to it automatically" (docs/reference/data-types/qbit.mdx, "Converting arrays to QBit"). An
-- integer array literal of a VALUES section stores the same vector as the column path.
-- Deliberately not asserted: the expression form of that same constant,
-- CAST([1, 2, 3, 4] AS Array(Int16)), is rejected with TYPE_MISMATCH by the Field path, because
-- `convert_array_to_qbit` (convertFieldToType.cpp:1297) accepts only Float64 Fields for floating
-- elements, while the column path and the literal above both accept it. That disagreement is a
-- defect of the product, tracked by https://github.com/ClickHouse/ClickHouse/issues/136031, so
-- this test records no expected result for it.
INSERT INTO q32 VALUES ('c integer literal', [1, 2, 3, 4]);
INSERT INTO q32 SELECT 'd column path of c', CAST([1, 2, 3, 4] AS Array(Int16));
SELECT 'BFloat16', s, v FROM q16 ORDER BY s;
SELECT 'Float32', s, v FROM q32 ORDER BY s;
SELECT 'Float64', s, v FROM q64 ORDER BY s;

SELECT '-- QBit constants that cannot be converted';
INSERT INTO q8 VALUES ('too few elements', [1.5, 2.5, 3]); -- { clientError TYPE_MISMATCH }
INSERT INTO q8 VALUES ('not finite', [inf, 1.5, 2.5, 3.5]); -- { clientError TYPE_MISMATCH }
-- A String element is not a number in either path: the column path reports CANNOT_PARSE_NUMBER.
INSERT INTO q32 VALUES ('not a number', CAST(['a', 'b', 'c', 'd'] AS Array(String))); -- { clientError TYPE_MISMATCH }
