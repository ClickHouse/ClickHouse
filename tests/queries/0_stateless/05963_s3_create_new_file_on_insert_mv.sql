-- Tags: no-fasttest
-- Tag no-fasttest: Depends on S3

-- `s3_create_new_file_on_insert` and `s3_truncate_on_insert` apply to an insert through a materialized view,
-- whether they are set for the insert or in the definition of the S3 table.
-- https://github.com/ClickHouse/ClickHouse/issues/47263

DROP TABLE IF EXISTS mv_05963;
DROP TABLE IF EXISTS source_05963;
DROP TABLE IF EXISTS s3_05963;

CREATE TABLE source_05963 (a UInt64) ENGINE = Null;

SELECT 'settings of the insert';
CREATE TABLE s3_05963 (a UInt64)
ENGINE = S3(s3_conn, filename = currentDatabase() || '/05963_session_{_partition_id}.parquet', format = Parquet, partition_strategy = 'wildcard')
PARTITION BY a;
CREATE MATERIALIZED VIEW mv_05963 TO s3_05963 AS SELECT a FROM source_05963;

INSERT INTO source_05963 VALUES (1);
INSERT INTO source_05963 VALUES (2);
INSERT INTO source_05963 SETTINGS s3_create_new_file_on_insert = 1 VALUES (1);
INSERT INTO source_05963 SETTINGS s3_create_new_file_on_insert = 1 VALUES (2);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_session_*', format = Parquet) ORDER BY _file;

DROP TABLE mv_05963;
DROP TABLE s3_05963;

-- An insert that does not set them, e.g. the one of a materialized view of a system log, which runs in no session,
-- has only the definition of the table to take them from.
SELECT 'create_new_file_on_insert in the definition';
CREATE TABLE s3_05963 (a UInt64)
ENGINE = S3(s3_conn, filename = currentDatabase() || '/05963_new_file_{_partition_id}.parquet', format = Parquet, partition_strategy = 'wildcard')
PARTITION BY a
SETTINGS s3_create_new_file_on_insert = 1;

-- The definition keeps the setting, so that it still applies once the table is loaded again.
SELECT create_table_query LIKE '%s3_create_new_file_on_insert = 1%' FROM system.tables WHERE database = currentDatabase() AND name = 's3_05963';
DETACH TABLE s3_05963;
ATTACH TABLE s3_05963;

CREATE MATERIALIZED VIEW mv_05963 TO s3_05963 AS SELECT a FROM source_05963;

INSERT INTO source_05963 VALUES (1);
INSERT INTO source_05963 VALUES (1);
INSERT INTO source_05963 VALUES (1);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_new_file_*', format = Parquet) ORDER BY _file;

-- A setting of the insert takes precedence over the one of the definition.
INSERT INTO source_05963 SETTINGS s3_create_new_file_on_insert = 0 VALUES (1); -- { serverError BAD_ARGUMENTS }

DROP TABLE mv_05963;
DROP TABLE s3_05963;

SELECT 'truncate_on_insert in the definition';
CREATE TABLE s3_05963 (a UInt64)
ENGINE = S3(s3_conn, filename = currentDatabase() || '/05963_truncate.parquet', format = Parquet)
SETTINGS s3_truncate_on_insert = 1;
CREATE MATERIALIZED VIEW mv_05963 TO s3_05963 AS SELECT a FROM source_05963;

INSERT INTO source_05963 VALUES (1);
INSERT INTO source_05963 VALUES (2);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_truncate*', format = Parquet) ORDER BY _file;

-- A setting of the insert takes precedence over the one of the definition.
INSERT INTO source_05963 SETTINGS s3_truncate_on_insert = 0, s3_create_new_file_on_insert = 1 VALUES (3);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_truncate*', format = Parquet) ORDER BY _file;

-- The two settings are taken together: an insert that sets only one of them does not get the other from the definition.
INSERT INTO source_05963 SETTINGS s3_create_new_file_on_insert = 1 VALUES (4);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_truncate*', format = Parquet) ORDER BY _file;

DROP TABLE mv_05963;
DROP TABLE s3_05963;
DROP TABLE source_05963;

SELECT 'create_new_file_on_insert in the definition of CREATE AS SELECT';
CREATE TABLE s3_05963
ENGINE = S3(s3_conn, filename = currentDatabase() || '/05963_ctas.parquet', format = Parquet)
SETTINGS s3_create_new_file_on_insert = 1
AS SELECT toUInt64(1) AS a;

INSERT INTO s3_05963 VALUES (2);
SELECT _file, a FROM s3(s3_conn, filename = currentDatabase() || '/05963_ctas*', format = Parquet) ORDER BY _file;

DROP TABLE s3_05963;
