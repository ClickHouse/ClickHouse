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

CREATE TABLE t_as_s3 AS s3('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION s3('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String') SELECT 'x'; -- { serverError BAD_ARGUMENTS }
SELECT * FROM s3(s3_conn, url = 'http://usr:pw@localhost:11111/test/a.csv', format = 'CSV', structure = 'a String'); -- { serverError BAD_ARGUMENTS }

-- The other S3-compatible services. `url` and `URL` give an `s3://` URL to the S3 storage.
SELECT * FROM gcs('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM cosn('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM oss('http://usr:pw@localhost:11111/test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM url('s3://usr:pw@test/a.csv', 'CSV', 'a String'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_gcs (a String) ENGINE = GCS('http://usr:pw@localhost:11111/test/a.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_cosn (a String) ENGINE = COSN('http://usr:pw@localhost:11111/test/a.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_oss (a String) ENGINE = OSS('http://usr:pw@localhost:11111/test/a.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_url (a String) ENGINE = URL('s3://usr:pw@test/a.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_queue (a String) ENGINE = S3Queue('http://usr:pw@localhost:11111/test/queue/*', NOSIGN, 'CSV') SETTINGS mode = 'unordered'; -- { serverError BAD_ARGUMENTS }

-- The data lakes on S3: the table functions, also the cluster ones, and the table engines.
SELECT * FROM iceberg('http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM icebergS3('http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM icebergCluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM icebergS3Cluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM deltaLake('http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM deltaLakeS3('http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM deltaLakeCluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM deltaLakeS3Cluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM hudi('http://usr:pw@localhost:11111/test/hudi/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM hudiCluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/hudi/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM paimon('http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM paimonS3('http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM paimonCluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SELECT * FROM paimonS3Cluster('test_shard_localhost', 'http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_iceberg (a String) ENGINE = Iceberg('http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_iceberg_s3 (a String) ENGINE = IcebergS3('http://usr:pw@localhost:11111/test/iceberg/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_delta (a String) ENGINE = DeltaLake('http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_delta_s3 (a String) ENGINE = DeltaLakeS3('http://usr:pw@localhost:11111/test/delta/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_hudi (a String) ENGINE = Hudi('http://usr:pw@localhost:11111/test/hudi/', NOSIGN); -- { serverError BAD_ARGUMENTS }
SET enable_paimon_storage_engine = 1;
CREATE TABLE t_paimon (a String) ENGINE = Paimon('http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_paimon_s3 (a String) ENGINE = PaimonS3('http://usr:pw@localhost:11111/test/paimon/', NOSIGN); -- { serverError BAD_ARGUMENTS }

-- The endpoint is checked after the disk is made, so skip the access check, which fails with these keys.
CREATE TABLE t_disk (a Int8) ENGINE = MergeTree ORDER BY a
    SETTINGS disk = disk(type = 's3', endpoint = 'http://usr:pw@localhost:11111/test/t_disk/', access_key_id = 'a', secret_access_key = 'b', skip_access_check = 1); -- { serverError BAD_ARGUMENTS }

-- Backups: the destination of a new BACKUP or RESTORE, also an empty user information, the base backup of a new query
-- and a new `Backup` database.
CREATE TABLE t_backup (a Int8) ENGINE = MergeTree ORDER BY a;
BACKUP TABLE t_backup TO S3('http://usr:pw@localhost:11111/test/06057_backup/', 'clickhouse', 'clickhouse'); -- { serverError BAD_ARGUMENTS }
BACKUP TABLE t_backup TO S3('http://@localhost:11111/test/06057_backup/', 'clickhouse', 'clickhouse'); -- { serverError BAD_ARGUMENTS }
RESTORE TABLE t_backup AS t_restored FROM S3('http://usr:pw@localhost:11111/test/06057_backup/', 'clickhouse', 'clickhouse'); -- { serverError BAD_ARGUMENTS }
BACKUP TABLE t_backup TO S3('http://localhost:11111/test/06057_backup_incremental/', 'clickhouse', 'clickhouse')
    SETTINGS base_backup = S3('http://usr:pw@localhost:11111/test/06057_backup/', 'clickhouse', 'clickhouse'); -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
    ENGINE = Backup('db', S3('http://usr:pw@localhost:11111/test/06057_backup/', 'clickhouse', 'clickhouse')); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_backup;

-- An S3 database with user information in its URL prefix, also an empty one.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3('http://usr:pw@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3('http://@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }

-- The S3 database engine does not show a table for such a URL. The same URL without user information is a table.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.`http://usr:pw@localhost:11111/test/a.csv`;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.`http://localhost:11111/test/a.csv`;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
