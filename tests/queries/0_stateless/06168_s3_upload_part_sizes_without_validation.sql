-- Tags: no-fasttest, no-random-detach
-- Tag no-fasttest: needs S3
-- Tag no-random-detach: the reattach before an `INSERT` with invalid part size settings fails, which leaves `t_engine` detached

-- S3 writes reject part size settings the upload buffers cannot work with, even with s3_validate_request_settings = 0.

CREATE TABLE t_engine (s String) ENGINE = S3(s3_conn, filename = currentDatabase() || '/06168_engine.tsv', format = 'TSV');

INSERT INTO t_engine SETTINGS s3_truncate_on_insert = 1, s3_upload_part_size_multiply_parts_count_threshold = 0
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO t_engine SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 1024, s3_upload_part_size_multiply_parts_count_threshold = 0
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

DROP TABLE t_engine;

-- The other cases use s3(), which builds the request settings of each query from scratch, so no case sees another's.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_factor.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 1024,
    s3_upload_part_size_multiply_factor = 0, s3_upload_part_size_multiply_parts_count_threshold = 1
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_min.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 0
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_bounds.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 2048, s3_max_upload_part_size = 1024
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_max.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 1024, s3_max_upload_part_size = 0
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

-- A strict part size uses none of these settings, so it still writes.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_strict.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1,
    s3_strict_upload_part_size = 5242880, s3_min_upload_part_size = 0,
    s3_upload_part_size_multiply_parts_count_threshold = 0, s3_upload_part_size_multiply_factor = 0
SELECT 'strict';
SELECT * FROM s3(s3_conn, filename = currentDatabase() || '/06168_strict.tsv', format = 'TSV', structure = 's String');

CREATE TABLE t_disk (s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = 's3', endpoint = 'http://localhost:11111/test/06168/', no_sign_request = 1, skip_access_check = 1);

INSERT INTO t_disk SETTINGS s3_validate_request_settings = 0,
    s3_max_single_part_upload_size = 1024, s3_min_upload_part_size = 1024, s3_upload_part_size_multiply_parts_count_threshold = 0
SELECT randomPrintableASCII(100) FROM numbers(100); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO t_disk VALUES ('kept');
SELECT * FROM t_disk;

DROP TABLE t_disk;

-- The second buffer would be 5 MiB * 2^44, which wraps to 0; it is capped at s3_max_upload_part_size instead.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_growth.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_truncate_on_insert = 1, s3_max_single_part_upload_size = 5242880,
    s3_min_upload_part_size = 5242880, s3_max_upload_part_size = 8388608,
    s3_upload_part_size_multiply_factor = 17592186044416, s3_upload_part_size_multiply_parts_count_threshold = 1
SELECT repeat('a', 1000000) FROM numbers(12); -- { serverError INVALID_SETTING_VALUE }

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/06168_growth.tsv', format = 'TSV', structure = 's String')
SETTINGS s3_validate_request_settings = 0, s3_truncate_on_insert = 1, s3_max_single_part_upload_size = 5242880,
    s3_min_upload_part_size = 5242880, s3_max_upload_part_size = 8388608,
    s3_upload_part_size_multiply_factor = 17592186044416, s3_upload_part_size_multiply_parts_count_threshold = 1
SELECT repeat('a', 1000000) FROM numbers(12);
SELECT count(), sum(length(s)) FROM s3(s3_conn, filename = currentDatabase() || '/06168_growth.tsv', format = 'TSV', structure = 's String');
