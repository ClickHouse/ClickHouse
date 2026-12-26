-- https://github.com/ClickHouse/ClickHouse/issues/146877
-- `CustomSeparated` must read what it has written also where a row is split into values before their types are known:
-- in header detection, in names and types rows, in schema inference and in `count`.

SET engine_file_truncate_on_insert = 1, schema_inference_use_cache_for_file = 0, use_cache_for_count_from_files = 0, optimize_count_from_files = 1;

SELECT 'Escaped, row delimiter that does not start with a tab or a line feed';

SELECT * FROM format(CustomSeparated, 'a UInt32, b UInt16', '1\t0>\n') SETTINGS format_custom_row_after_delimiter = '>\n';

SET format_custom_row_after_delimiter = '\r\n';
INSERT INTO FUNCTION file(currentDatabase() || '_1.txt', CustomSeparated, 'a UInt32, b UInt16') SELECT number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_1.txt', CustomSeparated, 'a UInt32, b UInt16') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_1.txt', CustomSeparated, 'a UInt32, b UInt16');

SET format_custom_row_after_delimiter = '>';
INSERT INTO FUNCTION file(currentDatabase() || '_2.txt', CustomSeparated, 'a UInt32, b UInt16') SELECT number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_2.txt', CustomSeparated, 'a UInt32, b UInt16') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_2.txt', CustomSeparated, 'a UInt32, b UInt16');

-- The row delimiter is a part of a value.
INSERT INTO FUNCTION file(currentDatabase() || '_3.txt', CustomSeparated, 'a Array(String)') SELECT ['p>q'] FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_3.txt', CustomSeparated, 'a Array(String)');
SELECT count() FROM file(currentDatabase() || '_3.txt', CustomSeparated, 'a Array(String)');
SELECT * FROM format(CustomSeparated, 'a Array(String), b UInt8', 'a\tb>[\'p>q\']\t1>');

SET format_custom_row_before_delimiter = 'row(', format_custom_row_after_delimiter = ')', format_custom_row_between_delimiter = ',', format_custom_field_delimiter = ';';
INSERT INTO FUNCTION file(currentDatabase() || '_4.txt', CustomSeparated, 'a UInt32, b UInt16') SELECT number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_4.txt', CustomSeparated, 'a UInt32, b UInt16') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_4.txt', CustomSeparated, 'a UInt32, b UInt16');
SET format_custom_row_before_delimiter = '', format_custom_row_between_delimiter = '', format_custom_field_delimiter = '\t';

SELECT 'Escaped, header rows and schema inference';

SET format_custom_row_after_delimiter = '>\n';
INSERT INTO FUNCTION file(currentDatabase() || '_5.txt', CustomSeparatedWithNames, 's String, a UInt32, b UInt16') SELECT 'x>\n\\y', number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_5.txt', CustomSeparatedWithNames, 's String, a UInt32, b UInt16') ORDER BY ALL;
SELECT a FROM file(currentDatabase() || '_5.txt', CustomSeparatedWithNames, 's String, a UInt32, b UInt16') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_5.txt', CustomSeparatedWithNames, 's String, a UInt32, b UInt16');
SELECT * FROM file(currentDatabase() || '_5.txt', CustomSeparated, 's String, a UInt32, b UInt16') ORDER BY ALL;
SELECT *, toTypeName(s), toTypeName(a) FROM file(currentDatabase() || '_5.txt', CustomSeparated) ORDER BY ALL;

INSERT INTO FUNCTION file(currentDatabase() || '_6.txt', CustomSeparatedWithNamesAndTypes, 'a UInt32, b UInt16') SELECT number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_6.txt', CustomSeparatedWithNamesAndTypes, 'a UInt32, b UInt16') ORDER BY ALL;
SELECT b FROM file(currentDatabase() || '_6.txt', CustomSeparatedWithNamesAndTypes, 'a UInt32, b UInt16');
SELECT * FROM file(currentDatabase() || '_6.txt', CustomSeparated, 'a UInt32, b UInt16') ORDER BY ALL;

-- An escaped quote in a header is not the row delimiter.
SET format_custom_row_after_delimiter = '\'';
INSERT INTO FUNCTION file(currentDatabase() || '_12.txt', CustomSeparatedWithNames, 'a UInt32, `it\'s` UInt32') SELECT number, 7 FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_12.txt', CustomSeparated, 'a UInt32, `it\'s` UInt32') ORDER BY ALL;

-- A value has the first character of the row delimiter, also when this value is skipped.
SET format_custom_row_after_delimiter = '>\n';
INSERT INTO FUNCTION file(currentDatabase() || '_13.txt', CustomSeparatedWithNames, 's String, a UInt32') SELECT 'p>q', number FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_13.txt', CustomSeparatedWithNames, 's String, a UInt32') ORDER BY ALL;
SELECT a FROM file(currentDatabase() || '_13.txt', CustomSeparatedWithNames, 's String, a UInt32') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_13.txt', CustomSeparatedWithNames, 's String, a UInt32');
INSERT INTO FUNCTION file(currentDatabase() || '_20.txt', CustomSeparatedWithNames, 'a String, m Array(String)') VALUES ('x', ['p>q']), ('y', ['r']);
SELECT a FROM file(currentDatabase() || '_20.txt', CustomSeparatedWithNames, 'a String, m Array(String)') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_20.txt', CustomSeparatedWithNames, 'a String, m Array(String)');
-- A row delimiter without a line feed can be a part of a skipped value: an error, and not a wrong value.
SET format_custom_row_after_delimiter = '>';
INSERT INTO FUNCTION file(currentDatabase() || '_21.txt', CustomSeparatedWithNames, 'a String, m Array(String)') VALUES ('x', ['p>q']), ('y', ['r']);
SELECT a FROM file(currentDatabase() || '_21.txt', CustomSeparatedWithNames, 'a String, m Array(String)') ORDER BY ALL; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM file(currentDatabase() || '_21.txt', CustomSeparated, 'a String') ORDER BY ALL; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(CustomSeparatedWithNames, 'a UInt32, b UInt16', 'a\tb>0\t7>'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

-- Every value can be the last one in its row. A row delimiter with a line feed still shows where the row ends.
SET input_format_custom_allow_variable_number_of_columns = 1, format_custom_row_after_delimiter = '>\n';
SELECT * FROM format(CustomSeparated, 'a UInt32, b UInt32', '1>\n2\t3>\n4\t5\t6>\n');
INSERT INTO FUNCTION file(currentDatabase() || '_17.txt', CustomSeparatedWithNames, 's String, a UInt32') SELECT 'p>q', number FROM numbers(2);
SELECT a FROM file(currentDatabase() || '_17.txt', CustomSeparatedWithNames, 's String, a UInt32') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_17.txt', CustomSeparatedWithNames, 's String, a UInt32');
-- Without a line feed it can be a part of any value: an error, and not lost or extra rows.
SET format_custom_row_after_delimiter = '>';
SELECT * FROM format(CustomSeparated, 'a UInt32, s String', '0\tx>1\ty>'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT * FROM format(CustomSeparated, 's String, a UInt32', 'x>y\t1>'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT a FROM file(currentDatabase() || '_21.txt', CustomSeparatedWithNames, 'a String, m Array(String)') ORDER BY ALL; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT count() FROM file(currentDatabase() || '_21.txt', CustomSeparatedWithNames, 'a String, m Array(String)'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
-- The line feed can belong to the field delimiter.
SET format_custom_field_delimiter = '\n', format_custom_row_after_delimiter = '>\n';
SELECT * FROM format(CustomSeparated, 'a UInt32, s String', '0\nx>\n1\ny>\n'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
INSERT INTO FUNCTION file(currentDatabase() || '_22.txt', CustomSeparatedWithNames, 's String, a UInt32') VALUES ('x>', 0), ('y', 1);
SELECT a FROM file(currentDatabase() || '_22.txt', CustomSeparatedWithNames, 's String, a UInt32') ORDER BY ALL; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT count() FROM file(currentDatabase() || '_22.txt', CustomSeparatedWithNames, 's String, a UInt32'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SET format_custom_field_delimiter = '\t';
SET input_format_custom_allow_variable_number_of_columns = 0;
SET format_custom_row_after_delimiter = '>\n';

SELECT * FROM format(CustomSeparated, '1\t0>\n2\t3>\n');
SELECT * FROM format(CustomSeparatedIgnoreSpaces, 'a UInt32, b UInt16', '1 ; 0 >\n') SETTINGS format_custom_field_delimiter = ';';
SET format_custom_row_after_delimiter = '\n';

SELECT 'CSV, a Tuple is written as several values';

SET format_custom_escaping_rule = 'CSV';
SELECT * FROM format(CustomSeparated, 'a UInt32, t Tuple(IPv6, String)', '1\t"fe80::1",""\n');
SELECT * FROM format(CustomSeparated, 'a UInt32, t Tuple(String, String)', '1\t"x" , "y"\n');

INSERT INTO FUNCTION file(currentDatabase() || '_7.txt', CustomSeparated, 't Tuple(String, UInt8, String), a UInt32') SELECT ('x', 1, 'p\n5\tz'), number FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_7.txt', CustomSeparated, 't Tuple(String, UInt8, String), a UInt32') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_7.txt', CustomSeparated, 't Tuple(String, UInt8, String), a UInt32');

SET format_custom_field_delimiter = '||', format_custom_row_after_delimiter = '>\n';
INSERT INTO FUNCTION file(currentDatabase() || '_8.txt', CustomSeparated, 'a UInt32, t Tuple(String, String)') SELECT number, ('x', 'y') FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_8.txt', CustomSeparated, 'a UInt32, t Tuple(String, String)') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_8.txt', CustomSeparated, 'a UInt32, t Tuple(String, String)');

-- The field and the row delimiter start with the delimiter of the tuple elements.
SET format_custom_field_delimiter = ',,', format_custom_row_after_delimiter = ',\n';
INSERT INTO FUNCTION file(currentDatabase() || '_9.txt', CustomSeparated, 't Tuple(String, String), u Tuple(String, String)') SELECT ('x', 'y'), ('z', toString(number)) FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_9.txt', CustomSeparated, 't Tuple(String, String), u Tuple(String, String)') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_9.txt', CustomSeparated, 't Tuple(String, String), u Tuple(String, String)');
SET format_custom_field_delimiter = '\t', format_custom_row_after_delimiter = '\n';

SELECT * FROM format(CustomSeparated, 'a UInt32, t Tuple(String, String)', '"a"\t"t"\n1\t"x","y"\n');
-- A tuple with the name of the column in it is not a header.
SELECT * FROM format(CustomSeparated, 'x Tuple(String, String)', '"x","y"\n');
SELECT * FROM format(CustomSeparated, '`x,"y"` Tuple(String, String)', '"x","y"\n"p","q"\n');
SELECT * FROM format(CustomSeparatedIgnoreSpaces, 't Tuple(String, String), a UInt32', '"x" , "y" ; 1 \n') SETTINGS format_custom_field_delimiter = ';';

-- The line feed is inside the quotes of the second element.
INSERT INTO FUNCTION file(currentDatabase() || '_10.txt', CustomSeparated, 't Tuple(UInt8, String)') SELECT (1, 'x\ny') FROM numbers(3);
SELECT count() FROM file(currentDatabase() || '_10.txt', CustomSeparated, 't Tuple(UInt8, String)');
SELECT count() FROM file(currentDatabase() || '_10.txt', CustomSeparated, 't Tuple(UInt8, String)') SETTINGS input_format_custom_detect_header = 0;

-- The elements of a tuple are separated by the field delimiter, and the header has one name for the tuple.
SET format_custom_field_delimiter = ',';
INSERT INTO FUNCTION file(currentDatabase() || '_14.txt', CustomSeparatedWithNames, 't Tuple(String, String), a UInt32') SELECT ('x', 'y'), number FROM numbers(2) SETTINGS output_format_csv_header_serialize_tuple_into_separate_columns = 0;
SELECT * FROM file(currentDatabase() || '_14.txt', CustomSeparated, 't Tuple(String, String), a UInt32') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_14.txt', CustomSeparated, 't Tuple(String, String), a UInt32');
INSERT INTO FUNCTION file(currentDatabase() || '_15.txt', CustomSeparatedWithNames, 't Tuple(String, String)') SELECT ('x', 'y') FROM numbers(2) SETTINGS output_format_csv_header_serialize_tuple_into_separate_columns = 0;
SELECT count() FROM file(currentDatabase() || '_15.txt', CustomSeparatedWithNames, 't Tuple(String, String)');
-- The same without a header.
INSERT INTO FUNCTION file(currentDatabase() || '_16.txt', CustomSeparated, 't Tuple(UInt8, String)') SELECT (1, 'x\ny') FROM numbers(3);
SELECT count() FROM file(currentDatabase() || '_16.txt', CustomSeparated, 't Tuple(UInt8, String)');
-- The row delimiter is the same as well.
SET format_custom_row_after_delimiter = ',';
INSERT INTO FUNCTION file(currentDatabase() || '_18.txt', CustomSeparated, 't Tuple(String, String)') SELECT ('x', 'y') FROM numbers(2);
SELECT count() FROM file(currentDatabase() || '_18.txt', CustomSeparated, 't Tuple(String, String)');
SET format_custom_row_after_delimiter = '\n';
-- Whitespace around the delimiter of the elements.
INSERT INTO FUNCTION file(currentDatabase() || '_19.txt', RawBLOB, 'data String') SELECT '"x" , "y"\n"x","y"\n';
SELECT count() FROM file(currentDatabase() || '_19.txt', CustomSeparated, 't Tuple(String, String)');
SET format_custom_field_delimiter = '\t';

SELECT 'CSV, not a Tuple';

SELECT * FROM format(CustomSeparatedIgnoreSpaces, 'a String, b String', '"a" , "b"\n"1" , "2"\n') SETTINGS format_custom_field_delimiter = ',';
INSERT INTO FUNCTION file(currentDatabase() || '_11.txt', LineAsString, 'line String') VALUES ('s\ta'), ('p,"q\t1'), ('r,"s\t2');
SELECT * FROM file(currentDatabase() || '_11.txt', CustomSeparated, 's String, a UInt32') ORDER BY ALL;
SELECT a FROM file(currentDatabase() || '_11.txt', CustomSeparatedWithNames, 's String, a UInt32') ORDER BY ALL;
SELECT count() FROM file(currentDatabase() || '_11.txt', CustomSeparatedWithNames, 's String, a UInt32');
-- A header with a wrong field delimiter is an error, not a single column with an unknown name.
SELECT * FROM format(CustomSeparatedWithNames, 'a UInt32, b UInt32', '"a","b"\n1,2\n'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
