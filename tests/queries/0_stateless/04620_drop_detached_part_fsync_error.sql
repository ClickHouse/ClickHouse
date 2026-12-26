-- Tags: no-parallel, no-fasttest, no-object-storage, no-replicated-database
-- Tag no-parallel: enables a server-wide ONCE failpoint that a concurrent directory sync could consume.
-- Tag no-object-storage: object storage disks do not sync local directories.
-- Tag no-replicated-database: the failpoint is enabled on one server only.

-- A failed sync of the `detached` directory must fail DROP DETACHED instead of acknowledging an unsynced drop.
DROP TABLE IF EXISTS t_dd_err;
CREATE TABLE t_dd_err (x UInt32) ENGINE = MergeTree ORDER BY x SETTINGS fsync_part_directory = 1, storage_policy = 'default';
INSERT INTO t_dd_err VALUES (1);
ALTER TABLE t_dd_err DETACH PARTITION tuple();

SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ALTER TABLE t_dd_err DROP DETACHED PARTITION tuple() SETTINGS allow_drop_detached = 1; -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;

SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_dd_err';
DROP TABLE t_dd_err;
