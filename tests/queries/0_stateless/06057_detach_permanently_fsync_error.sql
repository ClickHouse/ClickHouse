-- Tags: no-parallel, no-fasttest, no-object-storage, no-replicated-database
-- no-parallel: local_directory_sync_fail is a server-wide ONCE failpoint, so a concurrent directory sync would consume it.
-- no-object-storage: object-storage disks do not sync directories, so the failpoint never fires.
-- no-replicated-database: the DDL also runs on the other replicas, where the failpoint is not enabled.

-- A failed directory sync around the DETACH PERMANENTLY marker must fail the statement, not just be logged.

-- The `db disk` CI jobs keep database metadata on an object storage, which does not sync directories.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Atomic SETTINGS disk = 'default';
USE {CLICKHOUSE_DATABASE_2:Identifier};

DROP TABLE IF EXISTS t_detach_fsync_error;
CREATE TABLE t_detach_fsync_error (x UInt32) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_detach_fsync_error VALUES (1);

SET fsync_metadata = 1;

SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
DETACH TABLE t_detach_fsync_error PERMANENTLY; -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;

SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ATTACH TABLE t_detach_fsync_error; -- { serverError CANNOT_FSYNC }

-- The failed attempt already removed the marker; the retry must still sync the directory.
SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ATTACH TABLE t_detach_fsync_error; -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;

ATTACH TABLE t_detach_fsync_error;
SELECT count() FROM t_detach_fsync_error;

-- A plain DETACH creates no marker, so the next ATTACH has nothing to sync.
DETACH TABLE t_detach_fsync_error;
SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ATTACH TABLE t_detach_fsync_error;
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;
SELECT count() FROM t_detach_fsync_error;

DROP TABLE t_detach_fsync_error;

-- A failed full-definition ATTACH has already attached the table and removed the marker,
-- so the ATTACH after a plain DETACH must still sync the directory.
SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary SETTINGS disk = 'default';
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt32) ENGINE = MergeTree ORDER BY x;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1);
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t PERMANENTLY;

SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt32) ENGINE = MergeTree ORDER BY x; -- { serverError CANNOT_FSYNC }

-- Other tables have nothing to sync.
SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.u (x UInt32) ENGINE = Memory;
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;

DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
SYSTEM ENABLE FAILPOINT local_directory_sync_fail;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t; -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE FAILPOINT local_directory_sync_fail;

ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
