-- A skipped (unmatched) row must not influence the inferred schema, even when it refills the read buffer.
-- The session SETs override the runner's random max_read_buffer_size.
-- The skipped row is longer than the 1 MiB own memory of PeekableReadBuffer, so it is reallocated.
SET schema_inference_use_cache_for_file = 0, engine_file_truncate_on_insert = 1;
SET format_regexp = 'A*([0-9]+)', format_regexp_escaping_rule = 'Raw', format_regexp_skip_unmatched = 1, max_read_buffer_size = 4096;

INSERT INTO FUNCTION file(currentDatabase() || '_regexp_ctrl.txt', RawBLOB) SELECT repeat('A', 4094) || '42\n';
INSERT INTO FUNCTION file(currentDatabase() || '_regexp_own.txt', RawBLOB) SELECT repeat('A', 4094) || '42\n' || repeat('XX', 524289) || '\n';
INSERT INTO FUNCTION file(currentDatabase() || '_regexp_sub.txt', RawBLOB) SELECT '42\n' || repeat('XX', 524289) || '\n';
INSERT INTO FUNCTION file(currentDatabase() || '_regexp_none.txt', RawBLOB) SELECT 'X\nY\n';
INSERT INTO FUNCTION file(currentDatabase() || '_regexp_mid.txt', RawBLOB) SELECT '42\nX\n1.5\n';

DESCRIBE file(currentDatabase() || '_regexp_ctrl.txt', Regexp);
DESCRIBE file(currentDatabase() || '_regexp_own.txt', Regexp);
DESCRIBE file(currentDatabase() || '_regexp_sub.txt', Regexp);
DESCRIBE file(currentDatabase() || '_regexp_none.txt', Regexp);
-- A matching line after an unmatched one is still used, and an unmatched line counts toward the row limit.
DESCRIBE file(currentDatabase() || '_regexp_mid.txt', Regexp) SETTINGS format_regexp = 'A*([0-9.]+)';
DESCRIBE file(currentDatabase() || '_regexp_mid.txt', Regexp) SETTINGS format_regexp = 'A*([0-9.]+)', input_format_max_rows_to_read_for_schema_inference = 2;
DESCRIBE file(currentDatabase() || '_regexp_mid.txt', Regexp) SETTINGS format_regexp_skip_unmatched = 0; -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
