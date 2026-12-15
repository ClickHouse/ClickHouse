-- Time and Time64 values split by a read buffer boundary.

INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer.jsonl', 'RawBLOB')
SELECT '{"t":"12:34:56"}\n{"t":"-01:02:03"}\n{"t":"123:45:06"}\n{"t":"5:06:07"}\n{"t":"12:34"}\n{"t":"45"}\n{"t":"7"}\n'
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_time64_split_read_buffer.jsonl', 'RawBLOB')
SELECT '{"t":"12:34:56.789"}\n{"t":"-01:02:03.5"}\n{"t":"123:45:06"}\n{"t":"5:06:07.25"}\n'
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer.tsv', 'RawBLOB')
SELECT '12:34:56\n-01:02:03\n123:45:06\n5:06:07\n12:34\n'
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer.csv', 'RawBLOB')
SELECT '"12:34:56"\n"-01:02:03"\n"123:45:06"\n"5:06:07"\n"12:34"\n'
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer_custom.txt', 'RawBLOB')
SELECT '12:34:56:7\n-01:02:03:8\n123:45:06:9\n5:06:07:1\n'
SETTINGS engine_file_truncate_on_insert = 1;

SELECT t FROM file(currentDatabase() || '_time_split_read_buffer.jsonl', 'JSONEachRow', 't Time')
SETTINGS max_read_buffer_size = 8, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT t FROM file(currentDatabase() || '_time_split_read_buffer.jsonl', 'JSONEachRow', 't Time')
SETTINGS max_read_buffer_size = 5, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT t FROM file(currentDatabase() || '_time_split_read_buffer.jsonl', 'JSONEachRow', 't Time64(0)')
SETTINGS max_read_buffer_size = 8, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT t FROM file(currentDatabase() || '_time64_split_read_buffer.jsonl', 'JSONEachRow', 't Time64(3)')
SETTINGS max_read_buffer_size = 8, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT t FROM file(currentDatabase() || '_time_split_read_buffer.tsv', 'TSV', 't Time')
SETTINGS max_read_buffer_size = 4, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

SELECT t FROM file(currentDatabase() || '_time_split_read_buffer.csv', 'CSV', 't Time')
SETTINGS max_read_buffer_size = 4, storage_file_read_method = 'pread', input_format_parallel_parsing = 0;

-- A field delimiter equal to the time delimiter must not be read as part of the value.
SET format_custom_escaping_rule = 'Escaped', format_custom_field_delimiter = ':', input_format_custom_detect_header = 0, input_format_parallel_parsing = 0;

SELECT * FROM format(CustomSeparated, 't Time, n UInt8', '12:34:56:7') SETTINGS format_custom_row_after_delimiter = '';
SELECT * FROM format(CustomSeparated, 't Time64(0), n UInt8', '5:06:07:8') SETTINGS format_custom_row_after_delimiter = '';
SELECT * FROM format(CustomSeparated, 't Time64(3), n UInt8', '123:45:06.5:9') SETTINGS format_custom_row_after_delimiter = '';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_custom.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 4, storage_file_read_method = 'pread';

-- A short value followed by the ':' field delimiter, split by the read buffer.
INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer_short.txt', 'RawBLOB')
SELECT '12:7\n12:34:7\n12:34:56:7\n'
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_time_split_read_buffer_template.txt', 'RawBLOB')
SELECT '12:7\n12:34:7\n12:34:56:7'
SETTINGS engine_file_truncate_on_insert = 1;

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 3, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 4, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 5, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 6, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 7, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time, n UInt8')
SETTINGS max_read_buffer_size = 8, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_short.txt', 'CustomSeparated', 't Time64(3), n UInt8')
SETTINGS max_read_buffer_size = 3, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_template.txt', 'Template', 't Time, n UInt8')
SETTINGS format_template_row_format = '${t:Escaped}:${n:Escaped}', format_template_rows_between_delimiter = '\n', max_read_buffer_size = 3, storage_file_read_method = 'pread';

SELECT * FROM file(currentDatabase() || '_time_split_read_buffer_template.txt', 'Template', 't Time, n UInt8')
SETTINGS format_template_row_format = '${t:Escaped}:${n:Escaped}', format_template_rows_between_delimiter = '\n', max_read_buffer_size = 5, storage_file_read_method = 'pread';
