-- Tags: no-fasttest
-- Tag no-fasttest: needs s3

-- The queries with the setting are `INSERT`s, because the client applies the settings of a `SELECT` to its own output.
SELECT 'the functions return values without the mark';
DROP TABLE IF EXISTS formatted;
CREATE TABLE formatted (name String, value String) ENGINE = Memory;
INSERT INTO formatted SELECT 'formatRow', formatRow('CSV', number) FROM numbers(2) SETTINGS output_format_write_utf8_bom = 1;
INSERT INTO formatted SELECT 'formatRowNoNewline', formatRowNoNewline('CSV', number) FROM numbers(2) SETTINGS output_format_write_utf8_bom = 1;
INSERT INTO formatted SELECT 'groupFormat', groupFormat('CSV')(number) FROM numbers(2) SETTINGS output_format_write_utf8_bom = 1;
SELECT name, hex(value) FROM formatted ORDER BY ALL;
DROP TABLE formatted;

SELECT 'two inserts into a file';
INSERT INTO FUNCTION file(currentDatabase() || '_06446.csv', 'CSV', 'x UInt8') SELECT 1 SETTINGS output_format_write_utf8_bom = 1, engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06446.csv', 'CSV', 'x UInt8') SELECT 2 SETTINGS output_format_write_utf8_bom = 1;
SELECT hex(content) FROM file(currentDatabase() || '_06446.csv', 'RawBLOB', 'content String');

SELECT 's3';
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '_06446.csv', format = 'CSV', structure = 'x UInt8') SELECT 1 SETTINGS output_format_write_utf8_bom = 1, s3_truncate_on_insert = 1;
SELECT hex(content) FROM s3(s3_conn, filename = currentDatabase() || '_06446.csv', format = 'RawBLOB', structure = 'content String');
