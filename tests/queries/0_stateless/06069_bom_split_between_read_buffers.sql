-- A UTF-8 BOM is skipped even if it is split between read buffers.

INSERT INTO FUNCTION file(currentDatabase() || '_06069_bom.csv', RawBLOB) SELECT '\xEF\xBB\xBF"a\nb\nc\nd"\nvalue\n' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06069_bom.tsv', RawBLOB) SELECT '\xEF\xBB\xBFs\nvalue\n' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06069_not_bom.csv', RawBLOB) SELECT '\xEF\xBB\x80,1\n' SETTINGS engine_file_truncate_on_insert = 1;

SELECT s FROM file(currentDatabase() || '_06069_bom.csv', CSVWithNames, 's String') SETTINGS input_format_with_names_use_header = 0, input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = 2;
SELECT s FROM file(currentDatabase() || '_06069_bom.csv', CSVWithNames, 's String') SETTINGS input_format_with_names_use_header = 0, input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = 3;
SELECT s FROM file(currentDatabase() || '_06069_bom.tsv', TSVWithNames, 's String') SETTINGS input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = 2;

-- Bytes that only start like a BOM are kept.
SELECT hex(x), y FROM file(currentDatabase() || '_06069_not_bom.csv', CSV, 'x String, y UInt8') SETTINGS input_format_parallel_parsing = 0, storage_file_read_method = 'pread', max_read_buffer_size = 2;
