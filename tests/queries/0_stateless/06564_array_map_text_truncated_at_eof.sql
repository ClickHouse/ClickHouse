-- The error for an `Array` or `Map` that is cut after a whitespace does not depend on the size of the read buffer.

INSERT INTO FUNCTION file(currentDatabase() || '_array.tsv', RawBLOB, 's String') SELECT '[]\n[ ' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_map.tsv', RawBLOB, 's String') SELECT '{}\n{ ' SETTINGS engine_file_truncate_on_insert = 1;

SET input_format_tsv_detect_header = 0, input_format_parallel_parsing = 0, storage_file_read_method = 'pread', input_format_allow_errors_num = 10;

-- With 4 bytes, the buffer still holds the closing bracket of the previous row at the position after the end of the data.
SELECT * FROM file(currentDatabase() || '_array.tsv', TSV, 'a Array(UInt8)') SETTINGS max_read_buffer_size = 4; -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
SELECT * FROM file(currentDatabase() || '_array.tsv', TSV, 'a Array(UInt8)') SETTINGS max_read_buffer_size = 8; -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
SELECT * FROM file(currentDatabase() || '_map.tsv', TSV, 'm Map(UInt8, UInt8)') SETTINGS max_read_buffer_size = 4; -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
SELECT * FROM file(currentDatabase() || '_map.tsv', TSV, 'm Map(UInt8, UInt8)') SETTINGS max_read_buffer_size = 8; -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
