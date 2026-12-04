-- The CSV reader specialized for the table schema (`input_format_csv_specialized_reader`) must read
-- exactly what the generic reader reads. Every case is read with the setting on, then off.

SELECT 'integers, quotes and whitespace';
SELECT * FROM format(CSV, 'a UInt8, b Int16, c UInt32, d Int64', ' 1 ,"-2", \'3\',4\n5,6,7,-8\n') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'a UInt8, b Int16, c UInt32, d Int64', ' 1 ,"-2", \'3\',4\n5,6,7,-8\n') SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'empty fields';
SELECT * FROM format(CSV, 'a UInt64, b String, c Float64, d Date', ',,,\n1,x,2.5,2020-01-02\n') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'a UInt64, b String, c Float64, d Date', ',,,\n1,x,2.5,2020-01-02\n') SETTINGS input_format_csv_specialized_reader = 0;
SELECT * FROM format(CSV, 'b String, a UInt64', ',1\n"",2\n') SETTINGS input_format_csv_specialized_reader = 1, input_format_csv_empty_as_default = 0;
SELECT * FROM format(CSV, 'b String, a UInt64', ',1\n"",2\n') SETTINGS input_format_csv_specialized_reader = 0, input_format_csv_empty_as_default = 0;

SELECT 'null as default';
SELECT * FROM format(CSV, 'a UInt64, b String, c Nullable(Int32), d Decimal(10, 2)', '\\N,\\N,\\N,\\N\n1,\\x,2,3.5\n') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'a UInt64, b String, c Nullable(Int32), d Decimal(10, 2)', '\\N,\\N,\\N,\\N\n1,\\x,2,3.5\n') SETTINGS input_format_csv_specialized_reader = 0;
SELECT * FROM format(CSV, 'a UInt64, b String', '\\N,\\N\n') SETTINGS input_format_csv_specialized_reader = 1, input_format_null_as_default = 0; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(CSV, 'a UInt64, b String', '\\N,\\N\n') SETTINGS input_format_csv_specialized_reader = 0, input_format_null_as_default = 0; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

SELECT 'line endings and trailing delimiter';
SELECT * FROM format(CSV, 'a Int32, b String', '1,a\r\n2,"b"\r\n3,c,\n4,d') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'a Int32, b String', '1,a\r\n2,"b"\r\n3,c,\n4,d') SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'all typed kinds';
SELECT * FROM format(CSV, 'i8 Int8, u16 UInt16, f32 Float32, f64 Float64, d Date, d32 Date32, dt DateTime(\'UTC\'), d32v Decimal32(3), d64v Decimal64(4), d128v Decimal128(5), s String',
    '-1,65535,1.5,-2.25e3,2020-02-29,1900-01-01,2020-01-01 10:20:30,1.234,-5.6789,123456.78901,"a ""quoted"", string"\n') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'i8 Int8, u16 UInt16, f32 Float32, f64 Float64, d Date, d32 Date32, dt DateTime(\'UTC\'), d32v Decimal32(3), d64v Decimal64(4), d128v Decimal128(5), s String',
    '-1,65535,1.5,-2.25e3,2020-02-29,1900-01-01,2020-01-01 10:20:30,1.234,-5.6789,123456.78901,"a ""quoted"", string"\n') SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'whitespace in strings';
SELECT concat('[', s, ']'), n FROM format(CSV, 's String, n UInt8', '  padded  ,  7\n') SETTINGS input_format_csv_specialized_reader = 1, input_format_csv_trim_whitespaces = 0;
SELECT concat('[', s, ']'), n FROM format(CSV, 's String, n UInt8', '  padded  ,  7\n') SETTINGS input_format_csv_specialized_reader = 0, input_format_csv_trim_whitespaces = 0;

SELECT 'column mapping with names';
SELECT * FROM format(CSVWithNames, 'a UInt32, b String, c Date', 'c,extra,a\n2021-03-04,skipped,5\n2021-03-05,"skip, me",6\n') SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSVWithNames, 'a UInt32, b String, c Date', 'c,extra,a\n2021-03-04,skipped,5\n2021-03-05,"skip, me",6\n') SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'custom delimiter';
SELECT * FROM format(CSV, 'a UInt32, b Decimal(15, 2), c String', '1|2.50|x y\n2|3|"z|w"\n') SETTINGS input_format_csv_specialized_reader = 1, format_csv_delimiter = '|';
SELECT * FROM format(CSV, 'a UInt32, b Decimal(15, 2), c String', '1|2.50|x y\n2|3|"z|w"\n') SETTINGS input_format_csv_specialized_reader = 0, format_csv_delimiter = '|';

SELECT 'bad values';
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n3,c\n') SETTINGS input_format_csv_specialized_reader = 1, input_format_allow_errors_num = 1;
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n3,c\n') SETTINGS input_format_csv_specialized_reader = 0, input_format_allow_errors_num = 1;
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n3,c\n') SETTINGS input_format_csv_specialized_reader = 1, input_format_csv_use_default_on_bad_values = 1;
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n3,c\n') SETTINGS input_format_csv_specialized_reader = 0, input_format_csv_use_default_on_bad_values = 1;
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n') SETTINGS input_format_csv_specialized_reader = 1; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(CSV, 'a UInt32, b String', '1,a\nbad,b\n') SETTINGS input_format_csv_specialized_reader = 0; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
