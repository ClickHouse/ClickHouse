-- https://github.com/ClickHouse/ClickHouse/issues/47516
-- If no name in the header is a column of the table, the data is most likely parsed with wrong
-- settings, so it is an error instead of rows with only default values.

SET input_format_skip_unknown_fields = 1;

-- The file uses ';', but the delimiter is ',': the header is a single unknown column 'name;city'.
SELECT * FROM format(CSVWithNames, 'name String, city String', 'name;city\npablo;london\nraul;new york\n'); -- { serverError INCORRECT_DATA }
SELECT * FROM format(TSVWithNames, 'name String, city String', 'name;city\npablo;london\n'); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNamesAndTypes, 'name String, city String', 'name;city\nString;String\npablo;london\n'); -- { serverError INCORRECT_DATA }

-- With the right delimiter.
SELECT * FROM format(CSVWithNames, 'name String, city String', 'name;city\npablo;london\nraul;new york\n') SETTINGS format_csv_delimiter = ';';

-- Some columns of the header are known: the unknown ones are skipped and the missing ones are defaults.
SELECT * FROM format(CSVWithNames, 'name String, city String', 'name,country\npablo,uk\n');

-- Empty input has no header at all.
SELECT * FROM format(CSVWithNames, 'name String, city String', '');
SELECT * FROM format(TSVWithNames, 'name String, city String', '');

-- The previous behavior.
SELECT * FROM format(CSVWithNames, 'name String, city String', 'name;city\npablo;london\n') SETTINGS input_format_with_names_throw_if_no_column_matches = 0;

-- Reading the columns by their positions does not use the names.
SELECT * FROM format(CSVWithNames, 'name String', 'name;city\npablo;london\n') SETTINGS input_format_with_names_use_header = 0;

-- A file written before a column was added: reading only the new column gives defaults.
SELECT * FROM format(CSVWithNames, 'added UInt8', 'id\n1\n');
SELECT * FROM format(TSVWithNames, 'added UInt8', 'id\n1\n');
SELECT * FROM format(CSVWithNames, 'added UInt8, other String', 'id,name\n1,x\n');

-- Through a file with schema evolution, where the format gets only the requested columns.
INSERT INTO FUNCTION file(currentDatabase() || '_05813.csv', 'CSVWithNames', 'id UInt64') SELECT toUInt64(1) SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05813.csv', 'CSVWithNames', 'id UInt64, added UInt8');
SELECT added FROM file(currentDatabase() || '_05813.csv', 'CSVWithNames', 'id UInt64, added UInt8');
SELECT count() FROM file(currentDatabase() || '_05813.csv', 'CSVWithNames', 'id UInt64, added UInt8');

-- The wrong delimiter is detected when only some of the columns are read.
SELECT city FROM format(CSVWithNames, 'name String, city String', 'name;city\npablo;london\n'); -- { serverError INCORRECT_DATA }

-- A legitimate quoted name containing the delimiter of the format, when only a new column is read.
INSERT INTO FUNCTION file(currentDatabase() || '_05813_quoted.csv', 'CSVWithNames', '`name,city` UInt64') SELECT toUInt64(1) SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05813_quoted.csv', 'CSVWithNames', '`name,city` UInt64, city UInt8');
SELECT city FROM file(currentDatabase() || '_05813_quoted.csv', 'CSVWithNames', '`name,city` UInt64, city UInt8');
SELECT city FROM format(TSVWithNames, 'city UInt8', 'name\\tcity\n1\n');

-- A header with several names has the right delimiter.
SELECT city FROM format(CSVWithNames, 'city UInt8', 'name;city,id\n1,2\n');

-- The names of JSON formats are quoted.
SELECT city FROM format(JSONCompactEachRowWithNames, 'city UInt8', '["name;city"]\n[1]\n');

-- `CustomSeparated` with self-delimited names (the `JSON` escaping rule) and a multi-character field delimiter.
INSERT INTO FUNCTION file(currentDatabase() || '_05813_custom_json.tsv', 'CustomSeparatedWithNames', '`name;city` UInt64') SELECT toUInt64(1) SETTINGS engine_file_truncate_on_insert = 1, format_custom_escaping_rule = 'JSON';
SELECT * FROM file(currentDatabase() || '_05813_custom_json.tsv', 'CustomSeparatedWithNames', '`name;city` UInt64, city UInt8') SETTINGS format_custom_escaping_rule = 'JSON';
SELECT city FROM file(currentDatabase() || '_05813_custom_json.tsv', 'CustomSeparatedWithNames', '`name;city` UInt64, city UInt8') SETTINGS format_custom_escaping_rule = 'JSON';
INSERT INTO FUNCTION file(currentDatabase() || '_05813_custom_csv.txt', 'CustomSeparatedWithNames', '`name||city` UInt64') SELECT toUInt64(1) SETTINGS engine_file_truncate_on_insert = 1, format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';
SELECT * FROM file(currentDatabase() || '_05813_custom_csv.txt', 'CustomSeparatedWithNames', '`name||city` UInt64, city UInt8') SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';
SELECT city FROM file(currentDatabase() || '_05813_custom_csv.txt', 'CustomSeparatedWithNames', '`name||city` UInt64, city UInt8') SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';
