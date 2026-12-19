-- Tags: no-fasttest, no-replicated-database, no-msan, need-query-parameters
-- Tag no-fasttest: the S3Queue and data lake engines are not built in the fast test
-- Tag no-replicated-database: every replica would create the queue on the same Keeper path
-- Tag no-msan: DeltaLakeLocal needs delta-kernel-rs, which is not built with MSan

-- The valueless form of a Bool engine setting, `SETTINGS name`, means `name = true`. The queue and data lake
-- engines also derive the format settings of the table from this clause, which must not reject a setting of
-- the engine that is not a query-level setting.

-- A valueless queue setting in CREATE, also by its legacy `s3queue_` name and in an `AzureQueue`.
CREATE TABLE queue_a (x UInt64)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/06169_a/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', enable_hash_ring_filtering, s3queue_parallel_inserts, keeper_path = '/clickhouse/{database}/06169_a';
SELECT name, value, changed FROM system.s3_queue_settings
WHERE database = currentDatabase() AND table = 'queue_a' AND name IN ('enable_hash_ring_filtering', 'parallel_inserts') ORDER BY name;
SELECT extract(create_table_query, 'SETTINGS (.*), keeper_path') FROM system.tables WHERE database = currentDatabase() AND name = 'queue_a';

CREATE TABLE queue_az (x String)
ENGINE = AzureQueue('abfss://cont@acc.dfs.core.windows.net/06169_az/*.csv', 'sv=1&sig=2')
SETTINGS mode = 'unordered', enable_hash_ring_filtering, keeper_path = '/clickhouse/{database}/06169_az';
SELECT value, changed FROM system.azure_queue_settings
WHERE database = currentDatabase() AND table = 'queue_az' AND name = 'enable_hash_ring_filtering';

-- ALTER stores the valueless form, and the table loads again.
CREATE TABLE queue_b (x UInt64)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/06169_b/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06169_b';
ALTER TABLE queue_b MODIFY SETTING enable_hash_ring_filtering;
DETACH TABLE queue_b SYNC;
ATTACH TABLE queue_b;
SELECT value, changed FROM system.s3_queue_settings
WHERE database = currentDatabase() AND table = 'queue_b' AND name = 'enable_hash_ring_filtering';

-- The format settings of the clause still reach the parser: the header line is skipped.
SET s3_truncate_on_insert = 1;
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/06169/data.csv', format = CSV, structure = 's String')
VALUES ('header'), ('1'), ('2'), ('3');
CREATE TABLE queue_c (s String)
ENGINE = S3Queue(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/06169/*.csv', format = CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06169_c', parallel_inserts, input_format_csv_skip_first_lines = 1;
SELECT s FROM queue_c ORDER BY s SETTINGS stream_like_engine_allow_direct_select = 1;

-- A valueless format setting reaches the parser too: the quotes are removed. Also by its legacy `s3queue_` name.
INSERT INTO FUNCTION s3(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/06169_quotes/data.csv', format = TSVRaw, structure = 's String')
VALUES ('''alpha'''), ('''beta''');
CREATE TABLE queue_g (s String)
ENGINE = S3Queue(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/06169_quotes/*.csv', format = CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06169_g', format_csv_allow_single_quotes;
SELECT s FROM queue_g ORDER BY s SETTINGS stream_like_engine_allow_direct_select = 1;
CREATE TABLE queue_h (s String)
ENGINE = S3Queue(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/06169_quotes/*.csv', format = CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06169_h', s3queue_format_csv_allow_single_quotes;
SELECT s FROM queue_h ORDER BY s SETTINGS stream_like_engine_allow_direct_select = 1;

-- A valueless queue setting that is not a Bool is still rejected.
CREATE TABLE queue_d (x UInt64)
ENGINE = S3Queue('http://whatever-we-dont-care:9001/root/06169_d/', 'username', 'password', CSV)
SETTINGS mode = 'unordered', keeper_path = '/clickhouse/{database}/06169_d', processing_threads_num; -- { serverError TYPE_MISMATCH }

-- The data lake engines, also `DeltaLakeLocal`, whose factory entry declares the settings of the plain object storage.
CREATE TABLE iceberg_e (x Int32) ENGINE = IcebergLocal(currentDatabase() || '/06169/iceberg/') SETTINGS iceberg_use_version_hint;
SELECT extract(engine_full, 'SETTINGS.*') FROM system.tables WHERE database = currentDatabase() AND name = 'iceberg_e';
-- The setting takes effect: CREATE writes the version hint file.
SELECT count() FROM file(currentDatabase() || '/06169/iceberg/metadata/version-hint.text', 'RawBLOB');
CREATE TABLE delta_lake_e (x Int32) ENGINE = DeltaLakeLocal(currentDatabase() || '/06169/delta_lake/') SETTINGS iceberg_use_version_hint;
SELECT extract(engine_full, 'SETTINGS.*') FROM system.tables WHERE database = currentDatabase() AND name = 'delta_lake_e';

-- ALTER stores the valueless form of a data lake setting, and the table loads again.
CREATE TABLE iceberg_f (x Int32) ENGINE = IcebergLocal(currentDatabase() || '/06169/iceberg_f/');
ALTER TABLE iceberg_f MODIFY SETTING iceberg_use_version_hint;
DETACH TABLE iceberg_f SYNC;
ATTACH TABLE iceberg_f;
SELECT extract(engine_full, 'SETTINGS.*') FROM system.tables WHERE database = currentDatabase() AND name = 'iceberg_f';

DROP TABLE queue_a SYNC;
DROP TABLE queue_az SYNC;
DROP TABLE queue_b SYNC;
DROP TABLE queue_c SYNC;
DROP TABLE queue_g SYNC;
DROP TABLE queue_h SYNC;
DROP TABLE iceberg_e SYNC;
DROP TABLE delta_lake_e SYNC;
DROP TABLE iceberg_f SYNC;
