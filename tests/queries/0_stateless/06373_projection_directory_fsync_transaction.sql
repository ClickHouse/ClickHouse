-- Tags: no-ordinary-database, no-replicated-database, no-object-storage, no-shared-merge-tree
-- no-ordinary-database: transactions need an Atomic database.
-- no-replicated-database: a Replicated database runs DDL in its own context.
-- no-object-storage: object storage does not fsync directories.
-- no-shared-merge-tree: transactions are supported only by MergeTree.

-- A transactional merge syncs the directory of its result whatever `fsync_part_directory` says,
-- and that includes the directory of a projection merged in place inside it. So the merge of a
-- table with a projection syncs more directories than the merge of the same table without one.
-- Background merges are disabled, so `OPTIMIZE FINAL` is the only merger.
-- `min_bytes_for_full_part_storage = 0` keeps the parts in `Full` storage (the setting is randomized).

DROP TABLE IF EXISTS t_proj;
DROP TABLE IF EXISTS t_plain;

CREATE TABLE t_proj (id UInt64, key String, v UInt64, PROJECTION pr (SELECT key, sum(v) GROUP BY key))
ENGINE = MergeTree ORDER BY id
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0;

CREATE TABLE t_plain (id UInt64, key String, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0;

INSERT INTO t_proj SELECT number, toString(number % 10), number FROM numbers(1000);
INSERT INTO t_proj SELECT number, toString(number % 10), number FROM numbers(1000, 1000);
INSERT INTO t_plain SELECT number, toString(number % 10), number FROM numbers(1000);
INSERT INTO t_plain SELECT number, toString(number % 10), number FROM numbers(1000, 1000);

BEGIN TRANSACTION;
OPTIMIZE TABLE t_proj FINAL;
COMMIT;

BEGIN TRANSACTION;
OPTIMIZE TABLE t_plain FINAL;
COMMIT;

SYSTEM FLUSH LOGS part_log;

SELECT 'projection directory synced',
    (SELECT sum(ProfileEvents['DirectorySync']) FROM system.part_log
     WHERE database = currentDatabase() AND table = 't_proj' AND event_type = 'MergeParts')
  > (SELECT sum(ProfileEvents['DirectorySync']) FROM system.part_log
     WHERE database = currentDatabase() AND table = 't_plain' AND event_type = 'MergeParts');

SELECT key, sum(v) FROM t_proj GROUP BY key ORDER BY key
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj;
DROP TABLE t_plain;
