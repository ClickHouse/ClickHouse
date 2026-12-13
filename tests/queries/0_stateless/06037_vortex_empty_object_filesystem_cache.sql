-- Tags: no-fasttest, no-msan
-- no-fasttest: needs S3 and the Vortex format; no-msan: the Vortex format is not built with MSan

-- An empty object read as Vortex makes the reader issue a zero-length positional read, which must not reach the
-- filesystem cache. Every read below must fail with the format's own error, as the read without the cache does.

SET s3_skip_empty_files = 0, input_format_allow_seeks = 1, enable_parallel_replicas = 0,
    table_engine_read_through_distributed_cache = 0;

INSERT INTO FUNCTION s3(s3_conn, filename = '06037_empty.vortex', format = 'RawBLOB', structure = 's String')
SELECT '' SETTINGS s3_truncate_on_insert = 1;

SELECT _size FROM s3(s3_conn, filename = '06037_empty.vortex', format = 'One');

SELECT * FROM s3(s3_conn, filename = '06037_empty.vortex', format = 'Vortex', structure = 'x UInt64')
SETTINGS enable_filesystem_cache = 0; -- { serverError INCORRECT_DATA }

SELECT * FROM s3(s3_conn, filename = '06037_empty.vortex', format = 'Vortex', structure = 'x UInt64')
SETTINGS enable_filesystem_cache = 1, filesystem_cache_name = 'cache_for_readbigat',
    read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0,
    remote_filesystem_read_method = 'read'; -- { serverError INCORRECT_DATA }

SELECT * FROM s3(s3_conn, filename = '06037_empty.vortex', format = 'Vortex', structure = 'x UInt64')
SETTINGS enable_filesystem_cache = 1, filesystem_cache_name = 'cache_for_readbigat',
    read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0,
    remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1; -- { serverError INCORRECT_DATA }

SELECT * FROM s3(s3_conn, filename = '06037_empty.vortex', format = 'Vortex', structure = 'x UInt64')
SETTINGS enable_filesystem_cache = 1, filesystem_cache_name = 'cache_for_readbigat',
    read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 1,
    remote_filesystem_read_method = 'read'; -- { serverError INCORRECT_DATA }
