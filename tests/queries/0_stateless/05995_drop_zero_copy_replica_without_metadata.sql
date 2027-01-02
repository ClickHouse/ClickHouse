-- Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
-- Tag no-fasttest: needs the `s3_no_cache` storage policy
-- Tag no-replicated-database: detaches and drops one replica of a table
-- Tag no-parallel: uses SYSTEM DROP REPLICA

-- https://github.com/ClickHouse/ClickHouse/issues/136391
-- A zero-copy replica whose metadata was removed from Keeper must be droppable.
-- Its blobs are kept while the table still exists in Keeper, and removed once it does not.

SET max_execution_time = 60;

-- The other replica is alive: the blobs must be kept.
CREATE TABLE t_keep_1 (k UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_keep', '1') ORDER BY k
    SETTINGS storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1;
CREATE TABLE t_keep_2 (k UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_keep', '2') ORDER BY k
    SETTINGS storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1;
INSERT INTO t_keep_1 SELECT number, toString(number) FROM numbers(1000);
SYSTEM SYNC REPLICA t_keep_2;

-- The blobs both replicas reference
CREATE TABLE blobs_keep ENGINE = Memory AS SELECT remote_path FROM system.remote_data_paths
WHERE disk_name = 's3_no_cache' AND local_path LIKE concat('%', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_keep_2')), '%')
    AND remote_path IN (SELECT remote_path FROM system.remote_data_paths
        WHERE disk_name = 's3_no_cache' AND local_path LIKE concat('%', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_keep_1')), '%'));
SELECT count() > 0 FROM blobs_keep;

DETACH TABLE t_keep_2;
SYSTEM DROP REPLICA '2' FROM TABLE t_keep_1;
ATTACH TABLE t_keep_2;
SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_keep_2';

DROP TABLE t_keep_2 SYNC;

SYSTEM WAIT BLOBS CLEANUP 's3_no_cache';
SYSTEM FLUSH LOGS blob_storage_log;
SELECT count() FROM system.blob_storage_log WHERE event_type = 'Delete' AND remote_path IN (SELECT remote_path FROM blobs_keep);
SELECT count(), sum(k), sum(length(s)) FROM t_keep_1 SETTINGS use_uncompressed_cache = 0, use_page_cache_for_disks_without_file_cache = 0;

-- The table is gone from Keeper: the blobs must be removed.
CREATE TABLE t_rm_1 (k UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rm', '1') ORDER BY k
    SETTINGS storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1;
CREATE TABLE t_rm_2 (k UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rm', '2') ORDER BY k
    SETTINGS storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1;
INSERT INTO t_rm_1 SELECT number, toString(number) FROM numbers(1000);
SYSTEM SYNC REPLICA t_rm_2;

CREATE TABLE blobs_rm ENGINE = Memory AS SELECT remote_path FROM system.remote_data_paths
WHERE disk_name = 's3_no_cache' AND local_path LIKE concat('%', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_rm_2')), '%')
    AND remote_path IN (SELECT remote_path FROM system.remote_data_paths
        WHERE disk_name = 's3_no_cache' AND local_path LIKE concat('%', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_rm_1')), '%'));
SELECT count() > 0 FROM blobs_rm;

DETACH TABLE t_rm_2;
SYSTEM DROP REPLICA '2' FROM TABLE t_rm_1;
DROP TABLE t_rm_1 SYNC;
ATTACH TABLE t_rm_2;
SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_rm_2';

DROP TABLE t_rm_2 SYNC;

SYSTEM WAIT BLOBS CLEANUP 's3_no_cache';
SYSTEM FLUSH LOGS blob_storage_log;
SELECT countDistinct(remote_path) = (SELECT count() FROM blobs_rm) FROM system.blob_storage_log
WHERE event_type = 'Delete' AND error_code = 0 AND error = '' AND remote_path IN (SELECT remote_path FROM blobs_rm);

DROP TABLE t_keep_1 SYNC;
DROP TABLE blobs_keep;
DROP TABLE blobs_rm;
