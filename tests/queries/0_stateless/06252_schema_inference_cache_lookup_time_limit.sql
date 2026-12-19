-- Tags: no-fasttest
-- Tag no-fasttest: S3 (MinIO) and libarchive
-- Found by json_ast_sql_execution_fuzzer: with an unknown format, schema inference over a glob looked up the
-- schema cache for every source under every input format and did not stop at the time limit.
-- The first query of each pair has no limit and looks up every source; the second has a limit that is exceeded
-- before inference starts, in `break` mode so that it still succeeds, and must not look up the cache.
-- `file_break_template` must not build a key either: building the `Template` one reads its missing row format file.

INSERT INTO FUNCTION file(currentDatabase() || '_142828_f_{_partition_id}', 'TSV', 'x UInt64') PARTITION BY x SELECT number FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;
DESCRIBE file(currentDatabase() || '_142828_f_*') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0, log_comment = 'file_all' FORMAT Null;
DESCRIBE file(currentDatabase() || '_142828_f_*') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0.000001, timeout_overflow_mode = 'break', log_comment = 'file_break' FORMAT Null;
DESCRIBE file(currentDatabase() || '_142828_f_*') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0.000001, timeout_overflow_mode = 'break', format_template_row = '06252_absent_row_format', log_comment = 'file_break_template' FORMAT Null;
DESCRIBE file(currentDatabase() || '_142828_f_*') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0.000001, timeout_overflow_mode = 'throw', log_comment = 'file_throw' FORMAT Null; -- { serverError TIMEOUT_EXCEEDED }

INSERT INTO FUNCTION s3('http://localhost:11111/test/' || currentDatabase() || '_142828/f_{_partition_id}', 'test', 'testtest', 'TSV', 'x UInt64') PARTITION BY x SELECT number FROM numbers(100) SETTINGS s3_truncate_on_insert = 1;
DESCRIBE s3('http://localhost:11111/test/' || currentDatabase() || '_142828/f_*', 'test', 'testtest') SETTINGS schema_inference_use_cache_for_s3 = 1, schema_inference_mode = 'default', max_execution_time = 0, log_comment = 's3_all' FORMAT Null;
DESCRIBE s3('http://localhost:11111/test/' || currentDatabase() || '_142828/f_*', 'test', 'testtest') SETTINGS schema_inference_use_cache_for_s3 = 1, schema_inference_mode = 'default', max_execution_time = 0.000001, timeout_overflow_mode = 'break', log_comment = 's3_break' FORMAT Null;

DESCRIBE url('http://localhost:8123/?param_n={1..100}&param_db=' || currentDatabase() || '&query=SELECT+1') SETTINGS schema_inference_use_cache_for_url = 1, schema_inference_mode = 'default', use_hive_partitioning = 0, max_execution_time = 0, log_comment = 'url_all' FORMAT Null;
DESCRIBE url('http://localhost:8123/?param_n={1..100}&param_db=' || currentDatabase() || '&query=SELECT+1') SETTINGS schema_inference_use_cache_for_url = 1, schema_inference_mode = 'default', use_hive_partitioning = 0, max_execution_time = 0.000001, timeout_overflow_mode = 'break', log_comment = 'url_break' FORMAT Null;

INSERT INTO FUNCTION file(currentDatabase() || '_142828.zip', 'RawBLOB', 'x String', 'none') SELECT unhex('504b030414000000000000002100718ee2f2200000002000000001000000617b2278223a317d0a7b2278223a327d0a7b2278223a337d0a7b2278223a347d0a504b03041400000000000000210094b9e414100000001000000001000000617b2279223a357d0a7b2279223a367d0a504b030414000000000000002100ae4c84c00e0000000e00000001000000617b2278223a372c2279223a387d0a504b0102140314000000000000002100718ee2f2200000002000000001000000000000000000000080010000000061504b010214031400000000000000210094b9e414100000001000000001000000000000000000000080013f00000061504b0102140314000000000000002100ae4c84c00e0000000e00000001000000000000000000000080016e00000061504b050600000000030003008d0000009b0000000000') SETTINGS engine_file_truncate_on_insert = 1;
DESCRIBE file(currentDatabase() || '_142828.zip :: *') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0, log_comment = 'archive_all' FORMAT Null;
DESCRIBE file(currentDatabase() || '_142828.zip :: *') SETTINGS schema_inference_use_cache_for_file = 1, schema_inference_mode = 'default', max_execution_time = 0.000001, timeout_overflow_mode = 'break', log_comment = 'archive_break' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

-- 100 files, objects or URLs, and one archive: a lookup of every source misses at least once per source.
SELECT log_comment, if(endsWith(log_comment, '_all'), misses >= sources, misses = 0)
FROM
(
    SELECT log_comment, ProfileEvents['SchemaInferenceCacheMisses'] AS misses, if(startsWith(log_comment, 'archive'), 1, 100) AS sources
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type != 'QueryStart'
        AND log_comment IN ('file_all', 'file_break', 'file_break_template', 'file_throw', 's3_all', 's3_break', 'url_all', 'url_break', 'archive_all', 'archive_break')
)
ORDER BY log_comment;
