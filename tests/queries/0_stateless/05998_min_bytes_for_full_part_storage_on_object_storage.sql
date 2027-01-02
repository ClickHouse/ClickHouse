-- Tags: no-fasttest, no-random-merge-tree-settings
-- no-fasttest: needs disks on S3.
-- no-random-merge-tree-settings: the test is about the settings that choose the storage of a part,
-- and the randomization sets `min_bytes_for_full_part_storage` explicitly.

-- A table that writes new parts to object storage has its own size threshold of full part storage,
-- `min_bytes_for_full_part_storage_on_object_storage`.

DROP TABLE IF EXISTS t_os_default;
DROP TABLE IF EXISTS t_os_cache;
DROP TABLE IF EXISTS t_os_encrypted;
DROP TABLE IF EXISTS t_os_explicit;
DROP TABLE IF EXISTS t_os_one_byte;
DROP TABLE IF EXISTS t_os_zero;
DROP TABLE IF EXISTS t_os_zero_and_general;
DROP TABLE IF EXISTS t_os_general_only;
DROP TABLE IF EXISTS t_os_both;
DROP TABLE IF EXISTS t_os_size;
DROP TABLE IF EXISTS t_os_alter;
DROP TABLE IF EXISTS t_local_default;
DROP TABLE IF EXISTS t_local_own_threshold;
DROP TABLE IF EXISTS t_local_general;
DROP TABLE IF EXISTS t_tiered;

-- The default can be changed in the server configuration, so the expectation is derived from it:
-- unless it is zero, the parts of a table on object storage are packed.
CREATE TABLE t_os_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = 's3_disk';
INSERT INTO t_os_default SELECT number FROM numbers(1000);
SELECT 'object storage, default',
    part_storage_type = if((SELECT value FROM system.merge_tree_settings WHERE name = 'min_bytes_for_full_part_storage_on_object_storage') = '0', 'Full', 'Packed')
FROM system.parts WHERE database = currentDatabase() AND table = 't_os_default' AND active;

-- A cache or an encrypted disk over object storage is object storage as well.
CREATE TABLE t_os_cache (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_os_cache SELECT number FROM numbers(1000);
SELECT 'cache over object storage', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_cache' AND active;

CREATE TABLE t_os_encrypted (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 's3_no_cache_encrypted', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_os_encrypted SELECT number FROM numbers(1000);
SELECT 'encrypted object storage', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_encrypted' AND active;

CREATE TABLE t_os_explicit (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_os_explicit SELECT number FROM numbers(1000);
SELECT 'object storage, 1Gi', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_explicit' AND active;

CREATE TABLE t_os_one_byte (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = 1;
INSERT INTO t_os_one_byte SELECT number FROM numbers(1000);
SELECT 'object storage, 1 byte', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_one_byte' AND active;

-- Zero means that there is no separate threshold for object storage: the general one is used.
CREATE TABLE t_os_zero (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = 0;
INSERT INTO t_os_zero SELECT number FROM numbers(1000);
SELECT 'object storage, 0', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_zero' AND active;

CREATE TABLE t_os_zero_and_general (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = 0, min_bytes_for_full_part_storage = '1Gi';
INSERT INTO t_os_zero_and_general SELECT number FROM numbers(1000);
SELECT 'object storage, 0 and general 1Gi', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_zero_and_general' AND active;

-- The general threshold set explicitly is not replaced by the default of the threshold for object storage.
CREATE TABLE t_os_general_only (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage = 0;
INSERT INTO t_os_general_only SELECT number FROM numbers(1000);
SELECT 'object storage, general 0', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_general_only' AND active;

-- If both are set explicitly, the threshold for object storage is used.
CREATE TABLE t_os_both (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage = 0, min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_os_both SELECT number FROM numbers(1000);
SELECT 'object storage, general 0 and 1Gi', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_both' AND active;

-- The threshold is compared with the uncompressed size of the part, for inserts and for merges.
CREATE TABLE t_os_size (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = 100000;
SYSTEM STOP MERGES t_os_size;
INSERT INTO t_os_size SELECT number FROM numbers(5000);
INSERT INTO t_os_size SELECT number FROM numbers(5000, 5000);
INSERT INTO t_os_size SELECT number FROM numbers(10000, 5000);
SELECT 'object storage, inserts', rows, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_size' AND active ORDER BY min_block_number;
SYSTEM START MERGES t_os_size;
OPTIMIZE TABLE t_os_size FINAL;
SELECT 'object storage, merge', rows, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_size' AND active;
SELECT count(), sum(x) FROM t_os_size;

-- The setting can be changed and reset for an existing table, and it applies to the new parts.
CREATE TABLE t_os_alter (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = 's3_disk', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
SYSTEM STOP MERGES t_os_alter;
INSERT INTO t_os_alter SELECT number FROM numbers(1000);
ALTER TABLE t_os_alter MODIFY SETTING min_bytes_for_full_part_storage_on_object_storage = 1;
INSERT INTO t_os_alter SELECT number FROM numbers(1000);
ALTER TABLE t_os_alter MODIFY SETTING min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_os_alter SELECT number FROM numbers(1000);
SELECT 'object storage, altered', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_os_alter' AND active ORDER BY min_block_number;
SELECT count(), sum(x) FROM t_os_alter;

-- A table on a local disk does not use the threshold for object storage.
CREATE TABLE t_local_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'default';
INSERT INTO t_local_default SELECT number FROM numbers(1000);
SELECT 'local, default', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_local_default' AND active;

CREATE TABLE t_local_own_threshold (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 'default', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_local_own_threshold SELECT number FROM numbers(1000);
SELECT 'local, 1Gi for object storage', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_local_own_threshold' AND active;

CREATE TABLE t_local_general (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 'default', min_bytes_for_full_part_storage = '1Gi';
INSERT INTO t_local_general SELECT number FROM numbers(1000);
SELECT 'local, general 1Gi', part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_local_general' AND active;

-- Neither does a table that writes new parts to a local disk and moves them to object storage later.
CREATE TABLE t_tiered (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 'local_remote', min_bytes_for_full_part_storage_on_object_storage = '1Gi';
INSERT INTO t_tiered SELECT number FROM numbers(1000);
SELECT 'local volume first', disk_name, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_tiered' AND active;

DROP TABLE t_os_default;
DROP TABLE t_os_cache;
DROP TABLE t_os_encrypted;
DROP TABLE t_os_explicit;
DROP TABLE t_os_one_byte;
DROP TABLE t_os_zero;
DROP TABLE t_os_zero_and_general;
DROP TABLE t_os_general_only;
DROP TABLE t_os_both;
DROP TABLE t_os_size;
DROP TABLE t_os_alter;
DROP TABLE t_local_default;
DROP TABLE t_local_own_threshold;
DROP TABLE t_local_general;
DROP TABLE t_tiered;
