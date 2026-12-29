-- Tags: no-fasttest, no-msan
-- Tag no-fasttest: needs the S3 library
-- Tag no-msan: `deltaLake` is not built with MSan

-- S3 URLs do not support user information. All places that take an S3 URL in a new query reject it.

SELECT * FROM s3('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3('http://usr@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3('http://usr:pw@@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3('http://@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3('test/a.csv', 'CSV', 'a String') SETTINGS s3_base = 'http://usr:pw@localhost:11111/'; -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3Cluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_s3 (a String) ENGINE = S3('http://usr:pw@localhost:11111/test/a.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }

SELECT * FROM icebergS3('http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM deltaLake('http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM hudi('http://usr:pw@localhost:11111/test/hudi/', NOSIGN); -- { serverError BAD_ARGUMENTS }

-- The endpoint is checked after the disk is made, so skip the access check, which fails with these keys.
CREATE TABLE t_disk (a Int8) ENGINE = MergeTree ORDER BY a
    SETTINGS disk = disk(type = 's3', endpoint = 'http://usr:pw@localhost:11111/test/t_disk/', access_key_id = 'a', secret_access_key = 'b', skip_access_check = 1); -- { serverError BAD_ARGUMENTS }

-- An S3 database with user information in its URL prefix, also an empty one.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3('http://usr:pw@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3('http://@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }

-- The S3 database engine does not show a table for such a URL. The same URL without user information is a table.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.`http://usr:pw@localhost:11111/test/a.csv`;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.`http://localhost:11111/test/a.csv`;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
