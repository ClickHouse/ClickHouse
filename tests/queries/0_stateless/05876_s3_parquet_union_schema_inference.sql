-- Tags: no-fasttest
-- no-fasttest: depends on S3

SET schema_inference_mode = 'union';
SET schema_inference_make_columns_nullable = 1;
SET schema_inference_use_cache_for_s3 = 0;
SET s3_skip_empty_files = 1;
SET s3_truncate_on_insert = 1;
SET describe_compact_output = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = '05876/' || currentDatabase() || '/a.parquet', format = Parquet)
SELECT toUInt64(1) AS id, 'first' AS x;

INSERT INTO FUNCTION s3(s3_conn, filename = '05876/' || currentDatabase() || '/b.parquet', format = Parquet)
SELECT toUInt64(2) AS id, 'second' AS y;

INSERT INTO FUNCTION s3(s3_conn, filename = '05876/' || currentDatabase() || '/c.parquet', format = Parquet)
SELECT toUInt64(3) AS id, 'third' AS x;

DESCRIBE s3(s3_conn, filename = '05876/' || currentDatabase() || '/*.parquet') SETTINGS max_download_threads = 1;
DESCRIBE s3(s3_conn, filename = '05876/' || currentDatabase() || '/*.parquet') SETTINGS max_download_threads = 4;

SELECT * FROM s3(s3_conn, filename = '05876/' || currentDatabase() || '/*.parquet')
ORDER BY id SETTINGS max_download_threads = 4;

-- Prime a cache entry for a file in the batch, then check each file's schema and row count.
SET schema_inference_use_cache_for_s3 = 1;
DESCRIBE s3(s3_conn, filename = '05876/' || currentDatabase() || '/b.parquet') FORMAT Null;
DESCRIBE s3(s3_conn, filename = '05876/' || currentDatabase() || '/*.parquet') SETTINGS max_download_threads = 4;

SELECT splitByChar('/', source)[-1] AS file, schema, number_of_rows
FROM system.schema_inference_cache
WHERE source LIKE '%/05876/' || currentDatabase() || '/%.parquet' AND schema_inference_mode = 'UNION'
ORDER BY file;

INSERT INTO FUNCTION s3(s3_conn, filename = '05876/' || currentDatabase() || '/d.parquet', format = RawBLOB)
SELECT 'not a Parquet file';

DESCRIBE s3(s3_conn, filename = '05876/' || currentDatabase() || '/*.parquet')
SETTINGS max_download_threads = 4; -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
