-- Tags: no-fasttest
-- An unknown key-value argument of the S3 parser is rejected instead of being ignored (issue #132003).

SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', SECRET_ACCESS_KEY = 'x'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', secret_acess_key = 'x'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', compression = 'none'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', http_client = 'gcp_oauth'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', google_service_account_key = 'x'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', NOSIGN, 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM icebergS3('http://localhost:11111/test/05814_no_such_table/', foo_bar = 'x'); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_05814_engine (a UInt8, b UInt8, c UInt8) ENGINE = S3('http://localhost:11111/test/a.tsv', 'TSV', foo_bar = 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_05814_as AS s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_05814_queue (a String) ENGINE = S3Queue('http://localhost:11111/test/05814_queue/*', 'CSV', foo_bar = 'x') SETTINGS mode = 'unordered'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM (SELECT * FROM loop(s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x')) LIMIT 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM viewIfPermitted(SELECT 1 AS a, 2 AS b, 3 AS c ELSE s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x')); -- { serverError BAD_ARGUMENTS }

-- Every key the parser reads is still accepted.
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', format = 'TSV', structure = 'a UInt8, b UInt8, c UInt8', compression_method = 'none', no_sign = 1, storage_class_name = 'STANDARD');
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', storage_class = 'STANDARD', partition_strategy = 'wildcard', partition_columns_in_data_file = 1, upload_checksum_algorithm = 'CRC32', delete_checksum_algorithm = 'CRC32');
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', access_key_id = 'clickhouse', secret_access_key = 'clickhouse', session_token = '');

-- `throw_on_unknown_storage_setting = 0` ignores an unknown key again, also through `compatibility`.
SET throw_on_unknown_storage_setting = 0;
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x');
CREATE TABLE t_05814_engine (a UInt8, b UInt8, c UInt8) ENGINE = S3('http://localhost:11111/test/a.tsv', 'TSV', foo_bar = 'x');
SELECT count() FROM t_05814_engine;
DROP TABLE t_05814_engine;
-- A table stored with such a key is attached again with the check on, also an `AS gcs(...)` one (issue #139176).
CREATE TABLE t_05814_as_s3 (a UInt8, b UInt8, c UInt8) AS s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x');
CREATE TABLE t_05814_as_gcs (a UInt8, b UInt8, c UInt8) AS gcs('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x');
SET throw_on_unknown_storage_setting = 1;
DETACH TABLE t_05814_as_s3;
ATTACH TABLE t_05814_as_s3;
DETACH TABLE t_05814_as_gcs;
ATTACH TABLE t_05814_as_gcs;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_05814_as_%' ORDER BY name;
DROP TABLE t_05814_as_s3;
DROP TABLE t_05814_as_gcs;
SET throw_on_unknown_storage_setting = DEFAULT;
SET compatibility = '26.9';
SELECT count() FROM s3('http://localhost:11111/test/a.tsv', 'TSV', 'a UInt8, b UInt8, c UInt8', foo_bar = 'x');
