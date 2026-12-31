-- input_format_tsv_crlf_end_of_line must remove the '\r' of a CRLF line ending in the TSVRaw formats,
-- as it already does in TSV.

SET input_format_tsv_crlf_end_of_line = 1;

SELECT 'TSVWithNames (baseline)';
SELECT x, hex(s) FROM format(TSVWithNames, 'x UInt8, s String', 'x\ts\r\n1\tab\r\n2\tcd\r\n') ORDER BY x;

SELECT 'TSVRawWithNames';
SELECT x, hex(s) FROM format(TSVRawWithNames, 'x UInt8, s String', 'x\ts\r\n1\tab\r\n2\tcd\r\n') ORDER BY x;

SELECT 'TSVRaw, string in the last column';
SELECT x, hex(s) FROM format(TSVRaw, 'x UInt8, s String', '1\tab\r\n2\tcd\r\n') ORDER BY x;

SELECT 'TSVRaw, number in the last column';
SELECT s, x FROM format(TSVRaw, 's String, x UInt8', 'ab\t1\r\ncd\t2\r\n') ORDER BY x;

SELECT 'TSVRaw, date in the last column';
SELECT s, d FROM format(TSVRaw, 's String, d Date', 'ab\t2017-08-01\r\n') ORDER BY s;

SELECT 'TSVRaw, nullable last column';
SELECT x, s FROM format(TSVRaw, 'x UInt8, s Nullable(String)', '1\tab\r\n2\t\\N\r\n') ORDER BY x;

SELECT 'TSVRaw, a carriage return inside a field is kept';
SELECT hex(s) FROM format(TSVRaw, 's String', 'a\rb\r\n');

SELECT 'TSVRaw, no line ending at the end of the input';
SELECT x, hex(s) FROM format(TSVRaw, 'x UInt8, s String', '1\tab\r\n2\tcd') ORDER BY x;

SELECT 'TSVRawWithNamesAndTypes';
SELECT x, hex(s) FROM format(TSVRawWithNamesAndTypes, 'x\ts\r\nUInt8\tString\r\n1\tab\r\n') ORDER BY x;

SELECT 'RawWithNames, the last column is found by its name';
SELECT s, x FROM format(RawWithNames, 's String, x UInt8', 's\tx\r\nab\t1\r\n');

SELECT 'TSVRaw, schema inference';
SELECT toTypeName(c1), toTypeName(c2), c1, c2 FROM format(TSVRaw, 'ab\t1\r\ncd\t2\r\n') ORDER BY c2;
SELECT s, x, toTypeName(x) FROM format(TSVRawWithNames, 's\tx\r\nab\t1\r\ncd\t2\r\n') ORDER BY x;

SELECT 'TSVRaw, other types in the last column';
SELECT x FROM format(TSVRaw, 'x Nullable(UInt8)', '1\r\n\\N\r\n') ORDER BY x;
SELECT hex(x) FROM format(TSVRaw, 'x LowCardinality(String)', 'ab\r\n');
SELECT x FROM format(TSVRaw, 'x Enum8(\'a\' = 1, \'b\' = 2)', 'b\r\n');
SELECT x FROM format(TSVRaw, 'x Bool', 'true\r\n');
SELECT x FROM format(TSVRaw, 'x Array(UInt8)', '[1,2]\r\n');
SELECT x FROM format(TSVRaw, 'x Tuple(UInt8, String)', '(1,\'a\')\r\n');
SELECT x FROM format(TSVRaw, 'x DateTime(\'UTC\')', '2017-08-01 01:02:03\r\n');
SELECT x FROM format(TSVRaw, 'x Float64', '1.5\r\n');
SELECT x, variantType(x) FROM format(TSVRaw, 'x Variant(UInt8, String)', '1\r\nab\r\n\\N\r\n') ORDER BY variantType(x);
SELECT x, dynamicType(x) FROM format(TSVRaw, 'x Dynamic', '1\r\nab\r\n\\N\r\n') ORDER BY dynamicType(x);

SELECT 'TSVRaw, rows that end with CRLF and with LF';
SELECT x, hex(s) FROM format(TSVRaw, 'x UInt8, s String', '1\tab\r\n2\tcd\n3\tef\r\n') ORDER BY x;

SELECT 'TSVRaw, an empty last field';
SELECT x, hex(s) FROM format(TSVRaw, 'x UInt8, s String', '1\t\r\n');
SELECT x, y FROM format(TSVRaw, 'x UInt8, y UInt8', '1\t\r\n') SETTINGS input_format_tsv_empty_as_default = 1;

SELECT 'TSVRaw, only the carriage return of the line ending is removed';
SELECT hex(a), hex(b) FROM format(TSVRaw, 'a String, b String', '\r\tx\r\n');
SELECT hex(a), hex(b) FROM format(TSVRaw, 'a String, b String', 'x\t\r\r\n');

SELECT 'TSVRaw, a row with fewer columns';
SELECT x, s FROM format(TSVRaw, 'x UInt8, s String', '1\r\n2\tab\r\n') ORDER BY x SETTINGS input_format_tsv_allow_variable_number_of_columns = 1;

-- An empty field is NULL with an empty representation of NULL, in the last column and before it,
-- the same as in the rows that end with LF.
SELECT 'TSVRaw, an empty representation of NULL';
SELECT isNull(s), x FROM format(TSVRaw, 's Nullable(String), x UInt8', '\t1\r\n') SETTINGS format_tsv_null_representation = '';
SELECT isNull(n), x FROM format(TSVRaw, 'n Nullable(UInt8), x UInt8', '\t1\r\n') SETTINGS format_tsv_null_representation = '';
SELECT isNull(s), x FROM format(TSVRaw, 's LowCardinality(Nullable(String)), x UInt8', '\t1\r\n') SETTINGS format_tsv_null_representation = '';
SELECT n, x FROM format(TSVRaw, 'n UInt8, x UInt8', '\t1\r\n') SETTINGS format_tsv_null_representation = '', input_format_null_as_default = 1;
SELECT x, isNull(s) FROM format(TSVRaw, 'x UInt8, s Nullable(String)', '1\t\r\n') SETTINGS format_tsv_null_representation = '';
SELECT x, isNull(n) FROM format(TSVRaw, 'x UInt8, n Nullable(UInt8)', '1\t\r\n') SETTINGS format_tsv_null_representation = '';
SELECT x, n FROM format(TSVRaw, 'x UInt8, n UInt8', '1\t\r\n') SETTINGS format_tsv_null_representation = '', input_format_null_as_default = 1;

SELECT 'TSVRaw, a custom representation of NULL';
SELECT x, isNull(s), s FROM format(TSVRaw, 'x UInt8, s Nullable(String)', '1\tNULL\r\n2\tNULLS\r\n3\tNUL\r\n') ORDER BY x SETTINGS format_tsv_null_representation = 'NULL';

-- Such a representation of NULL does not fit into a field or can end with the '\r' of the line ending. It is still found.
SELECT 'TSVRaw, a representation of NULL with a tab and with a carriage return at the end';
SELECT x, isNull(s) FROM format(TSVRaw, 'x UInt8, s Nullable(String)', '1\ta\tb\r\n2\tab\r\n') ORDER BY x SETTINGS format_tsv_null_representation = 'a\tb';
SELECT x, isNull(s) FROM format(TSVRaw, 'x UInt8, s Nullable(String)', '1\tN\r\n2\tab\r\n') ORDER BY x SETTINGS format_tsv_null_representation = 'N\r';

-- The same for a custom representation of a Bool value, also in a row that ends with '\n'.
SELECT 'TSVRaw, a representation of Bool with a tab and with a carriage return at the end';
SELECT toUInt8(b), n FROM format(TSVRaw, 'b Bool, n UInt8', 'is\ttrue\t7\n') SETTINGS bool_true_representation = 'is\ttrue';
SELECT n, toUInt8(b) FROM format(TSVRaw, 'n UInt8, b Bool', '7\tis\ttrue\n') SETTINGS bool_true_representation = 'is\ttrue';
SELECT toUInt8(b), n FROM format(TSVRaw, 'b Bool, n UInt8', 'no\tpe\t7\n') SETTINGS bool_false_representation = 'no\tpe';
SELECT n, toUInt8(b) FROM format(TSVRaw, 'n UInt8, b Bool', '7\tY\r\n') SETTINGS bool_true_representation = 'Y\r';

-- The text that the reader of a value has not read is an error, it must not be dropped along with the field.
SELECT 'TSVRaw, text after a value';
SELECT isNull(s) FROM format(TSVRaw, 's Nullable(String)', '\\N\rgarbage\r\n'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT n FROM format(TSVRaw, 'n UInt8', '\\N\rgarbage\r\n') SETTINGS input_format_null_as_default = 1; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT isNull(s), x FROM format(TSVRaw, 's Nullable(String), x UInt8', '\\N\rgarbage\t1\r\n'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT x FROM format(TSVRaw, 'x UInt8', '1x\r\n'); -- { serverError UNEXPECTED_DATA_AFTER_PARSED_VALUE }
SELECT x, y FROM format(TSVRaw, 'x UInt8, y UInt8', '1\t2\r\r\n'); -- { serverError UNEXPECTED_DATA_AFTER_PARSED_VALUE }

-- With a 16-byte buffer a read ends with the '\r' of the first row and another one with the '\r' of the third row,
-- which takes several reads. With a 15-byte buffer a read ends with the last character of the first row.
SELECT 'TSVRaw, a line ending at the end of a read buffer';
INSERT INTO FUNCTION file(currentDatabase() || '_tsv_raw_crlf_end_of_line.tsv', 'RawBLOB')
SELECT '1\tabcdefghijklm\r\n2\tno\r\n333\tpqrstuvwxyzabcdefghijklmnopqrstuvwxyz\r\n' SETTINGS engine_file_truncate_on_insert = 1;

SELECT x, s FROM file(currentDatabase() || '_tsv_raw_crlf_end_of_line.tsv', 'TSVRaw', 'x UInt16, s String') ORDER BY x
SETTINGS max_read_buffer_size = 16, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT x, s FROM file(currentDatabase() || '_tsv_raw_crlf_end_of_line.tsv', 'TSVRaw', 'x UInt16, s String') ORDER BY x
SETTINGS max_read_buffer_size = 15, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT c1, c2 FROM file(currentDatabase() || '_tsv_raw_crlf_end_of_line.tsv', 'TSVRaw') ORDER BY c1
SETTINGS max_read_buffer_size = 16, storage_file_read_method = 'pread', input_format_parallel_parsing = 0, schema_inference_use_cache_for_file = 0;

SELECT 'TSVRaw, the setting is off';
SELECT hex(s) FROM format(TSVRaw, 's String', 'ab\r\n') SETTINGS input_format_tsv_crlf_end_of_line = 0; -- { serverError INCORRECT_DATA }
