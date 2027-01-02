-- Tags: no-fasttest, no-parallel-replicas, no-random-detach, no-parallel
-- no-random-detach: test checks system.parts
-- Tag no-fasttest: Depends on S3
-- Tag no-parallel-replicas: asserts on `ProfileEvents` of the initial query, but with parallel replicas the replicas read the files
-- Tag no-parallel: the files have fixed S3 paths, and a concurrent run of the same test overwrites them while this one reads them (`S3 object ... was replaced during read`)

SET s3_truncate_on_insert = 1,
    s3_list_object_keys_size = 100;

DROP TABLE IF EXISTS 03741_data, 03741_filter;

INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/03741_data/file1.parquet', format = Parquet) SELECT number FROM numbers(10);
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/03741_data/file2.parquet', format = Parquet) SELECT number FROM numbers(10);
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/03741_data/nested/file3.parquet', format = Parquet) SELECT number FROM numbers(10);
INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/03741_data/nested/file4.parquet', format = Parquet) SELECT number FROM numbers(10);

CREATE TABLE 03741_data ( number UInt64 )
ENGINE = S3(s3_conn, url = 'http://localhost:11111/test/03741_data/**', format = Parquet);

CREATE TABLE 03741_filter ( path String ) ENGINE = MergeTree ORDER BY tuple()
AS
SELECT 'test/03741_data/file1.parquet' UNION ALL SELECT 'test/03741_data/nested/file3.parquet';

SELECT _path, count() FROM 03741_data GROUP BY 1 ORDER BY 1;

SELECT count() FROM 03741_data WHERE _path = 'test/03741_data/file1.parquet';
SELECT count() FROM 03741_data WHERE _path != 'test/03741_data/file1.parquet';
SELECT count() FROM 03741_data WHERE _path = 'clickhouse/fake_directory/file1.parquet';

SELECT count() FROM 03741_data WHERE _path IN ('test/03741_data/file1.parquet', 'test/03741_data/file2.parquet');
SELECT count() FROM 03741_data WHERE _path NOT IN ('test/03741_data/file1.parquet', 'test/03741_data/file2.parquet');
SELECT count() FROM 03741_data WHERE _path IN ('clickhouse/fake_directory/fake.parquet');
SELECT count() FROM 03741_data WHERE _path IN ('clickhouse/fake_directory/fake.parquet', 'test/03741_data/nested/file3.parquet');
SELECT count() FROM 03741_data WHERE _path NOT IN ('clickhouse/fake_directory/fake.parquet', 'test/03741_data/nested/file3.parquet');

SELECT count() FROM 03741_data WHERE _path IN (03741_filter);
SELECT count() FROM 03741_data WHERE _path NOT IN (03741_filter);

SELECT count() FROM 03741_data WHERE _path IN (SELECT * FROM 03741_filter WHERE path LIKE '%nested%');
SELECT count() FROM 03741_data WHERE _path NOT IN (SELECT * FROM 03741_filter WHERE path LIKE '%nested%');
SELECT count() FROM 03741_data WHERE _path IN (SELECT * FROM 03741_filter UNION ALL SELECT 'clickhouse/fake_directory/fake.parquet');
SELECT count() FROM 03741_data WHERE _path NOT IN (SELECT * FROM 03741_filter UNION ALL SELECT 'clickhouse/fake_directory/fake.parquet');

SELECT count() FROM 03741_data WHERE _path = 'test/03741_data/file1.parquet' AND number > 5;
SELECT count() FROM 03741_data WHERE _path = 'test/03741_data/file1.parquet' OR number > 5;
SELECT count() FROM 03741_data WHERE (_path = 'test/03741_data/file1.parquet' OR _path IN (SELECT 'test/03741_data/nested/file4.parquet')) AND number < 3;
SELECT count() FROM 03741_data WHERE (_path = 'test/03741_data/file1.parquet' AND number = 2) OR (_path = 'test/03741_data/nested/file4.parquet' AND number = 4);
SELECT count() FROM 03741_data WHERE (_path = 'test/03741_data/file1.parquet' OR number = 2) AND (_path = 'test/03741_data/file2.parquet' OR number <= 1);

SELECT count() FROM 03741_data WHERE substr(_path, 1, 23) = 'test/03741_data/nested/';

SELECT count() FROM 03741_data WHERE _path = 'test/03741_data/file2.parquet'
SETTINGS s3_path_filter_limit = 0;

SELECT count() FROM 03741_data WHERE _path IN ('test/03741_data/file1.parquet', 'test/03741_data/file2.parquet')
SETTINGS s3_path_filter_limit = 1;

SELECT count() FROM 03741_data WHERE _path IN ('test/03741_data/file1.parquet', 'test/03741_data/file2.parquet')
SETTINGS s3_path_filter_limit = 2;

SYSTEM FLUSH LOGS query_log;

SELECT '';
SELECT ProfileEvents['S3ListObjects'], ProfileEvents['EngineFileLikeReadFiles']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
  AND log_comment like '%03741_s3_glob_table_path_pushdown%'
  AND query_kind = 'Select'
  AND type = 'QueryFinish'
  -- Exclude the SELECT '' separators (they don't scan 03741_data). Backticks required:
  -- tables[] stores the digit-prefixed name quoted as `03741_data`.
  AND has(tables, currentDatabase() || '.`03741_data`')
ORDER BY event_time_microseconds;

-- Mutually exclusive filter uses glob iterator, and do some list ops, so
-- checking only the result, as this behavior can change in future
SELECT '';
SELECT count() FROM 03741_data WHERE _path = 'test/03741_data/file1.parquet' AND _path = 'test/03741_data/file2.parquet';

DROP TABLE 03741_data, 03741_filter;
