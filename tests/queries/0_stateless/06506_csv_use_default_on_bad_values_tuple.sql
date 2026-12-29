-- With `input_format_csv_use_default_on_bad_values`, a `Tuple` read from separate columns takes the fields of all its elements,
-- so valid values are read, a bad value becomes the default, and the columns after the `Tuple` stay in place.

SET input_format_csv_detect_header = 0;
SET input_format_csv_use_default_on_bad_values = 1;

SELECT 'valid values';
SELECT * FROM format(CSV, 't Tuple(UInt64, String), z UInt64', $$5,x,7$$);
SELECT * FROM format(CSVWithNames, 't Tuple(UInt64, String)', $$t
5,x$$);
SELECT * FROM format(CSV, 'a UInt64, t Tuple(UInt64, Tuple(UInt64, String)), z UInt64', $$1,2,3 , "x,""y",7$$);

SELECT 'bad first and bad last element';
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$foo,6,7
5,foo,8
5,6,9$$) ORDER BY z;

SELECT 'bad element of a nested tuple';
SELECT * FROM format(CSV, 'a UInt64, t Tuple(UInt64, Tuple(UInt64, String)), z UInt64', $$1,2,foo,x,7$$);

SELECT 'NULL for a whole nested tuple';
SELECT * FROM format(CSV, 't Tuple(UInt64, Tuple(UInt64, UInt64), UInt64), z UInt64', $$1,\N,3,7$$);
SELECT * FROM format(CSV, 't Tuple(Tuple(UInt64, UInt64)), z UInt64', $$\N,7$$);

SELECT 'row that ends inside the tuple';
SELECT * FROM format(CSV, 't Tuple(UInt64, String)', $$5
5,x$$) ORDER BY t;

SELECT 'empty last element';
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$5,,7$$);
SELECT * FROM format(CSV, 't Tuple(UInt64, Nullable(UInt64)), z UInt64', $$5,,7$$) SETTINGS format_csv_null_representation = '';

SELECT 'variable number of columns';
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$5,6,7$$) SETTINGS input_format_csv_allow_variable_number_of_columns = 1;

SELECT 'tuple in one field';
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$"(5,6)",7$$) SETTINGS input_format_csv_deserialize_separate_columns_into_tuple = 0;
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$"(5,6)",7$$); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(CSV, 't Tuple(UInt64, UInt64), z UInt64', $$foo,7$$); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
