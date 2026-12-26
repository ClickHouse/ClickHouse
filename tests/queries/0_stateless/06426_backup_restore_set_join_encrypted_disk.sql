-- Tags: no-fasttest
-- no-fasttest: needs the encrypted disk `s3_no_cache_encrypted` over S3.

-- A backup of a `Set` or `Join` on an encrypted disk keeps its files encrypted (`decrypt_files_from_encrypted_disks = 0`).
-- Restoring it into a table with `persistent = 0` on an encrypted disk must load the data, as it does for a persistent table.

DROP TABLE IF EXISTS set_src;
DROP TABLE IF EXISTS set_np;
DROP TABLE IF EXISTS join_src;
DROP TABLE IF EXISTS join_np;

CREATE TABLE set_src (k UInt64) ENGINE = Set SETTINGS disk = 's3_no_cache_encrypted';
INSERT INTO set_src VALUES (42);
BACKUP TABLE set_src TO Memory('set_encrypted_b') FORMAT Null;

CREATE TABLE set_np (k UInt64) ENGINE = Set SETTINGS disk = 's3_no_cache_encrypted', persistent = 0;
RESTORE TABLE set_src AS set_np FROM Memory('set_encrypted_b') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT 'set', 42 IN set_np;
-- The restore keeps no data file, so the table is empty again after a reload.
DETACH TABLE set_np;
ATTACH TABLE set_np;
SELECT 'set reattached', 42 IN set_np;

CREATE TABLE join_src (k UInt64, v String) ENGINE = Join(ANY, LEFT, k) SETTINGS disk = 's3_no_cache_encrypted';
INSERT INTO join_src VALUES (1, 'a');
BACKUP TABLE join_src TO Memory('join_encrypted_b') FORMAT Null;

CREATE TABLE join_np (k UInt64, v String) ENGINE = Join(ANY, LEFT, k) SETTINGS disk = 's3_no_cache_encrypted', persistent = 0;
RESTORE TABLE join_src AS join_np FROM Memory('join_encrypted_b') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT 'join', joinGet(join_np, 'v', toUInt64(1));
DETACH TABLE join_np;
ATTACH TABLE join_np;
SELECT 'join reattached', joinGet(join_np, 'v', toUInt64(1));

DROP TABLE set_src;
DROP TABLE set_np;
DROP TABLE join_src;
DROP TABLE join_np;
