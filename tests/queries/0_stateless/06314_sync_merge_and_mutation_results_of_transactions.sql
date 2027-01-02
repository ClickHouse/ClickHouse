-- Tags: no-ordinary-database, no-replicated-database, no-object-storage, no-shared-merge-tree, no-random-detach
-- no-ordinary-database: transactions need an Atomic database.
-- no-replicated-database: a Replicated database runs ALTER in its own context, so the mutation loses its transaction.
-- no-object-storage: object storage does not fsync files.
-- no-shared-merge-tree: transactions are supported only by MergeTree.
-- Tag no-random-detach: checks the in-memory state of the parts after merges and mutations, which a reattached table loads from disk again

-- Once a commit records the source parts of a merge or mutation as removed, the part that replaces
-- them is synced, files and directory, whatever the fsync settings say (issue #144151).
-- Background merges are disabled, so `OPTIMIZE FINAL` is the only merger.
-- `min_bytes_for_full_part_storage = 0` keeps `Full` storage, so `system.parts.files` counts the files on disk.
-- `old_parts_lifetime = 3600` keeps the mutated parts in `system.parts`.

DROP TABLE IF EXISTS t_merge;
DROP TABLE IF EXISTS t_merge_sync;
DROP TABLE IF EXISTS t_mut;
DROP TABLE IF EXISTS t_plain;

CREATE TABLE t_merge (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0,
         old_parts_lifetime = 3600;

-- Differs from `t_merge` only by syncing every merge result.
CREATE TABLE t_merge_sync (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0,
         old_parts_lifetime = 3600;

CREATE TABLE t_mut (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0,
         old_parts_lifetime = 3600;

CREATE TABLE t_plain (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 0, min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         fsync_part_directory = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0,
         old_parts_lifetime = 3600;

-- The parts are written without a transaction.
INSERT INTO t_merge SELECT number, 0 FROM numbers(1000);
INSERT INTO t_merge SELECT number + 1000, 0 FROM numbers(1000);
INSERT INTO t_merge_sync SELECT number, 0 FROM numbers(1000);
INSERT INTO t_merge_sync SELECT number + 1000, 0 FROM numbers(1000);
INSERT INTO t_mut SELECT number, 0 FROM numbers(1000);
INSERT INTO t_mut SELECT number + 1000, 0 FROM numbers(1000);
INSERT INTO t_plain SELECT number, 0 FROM numbers(1000);
INSERT INTO t_plain SELECT number + 1000, 0 FROM numbers(1000);

-- The first transaction of the table merges its parts.
BEGIN TRANSACTION;
OPTIMIZE TABLE t_merge FINAL;
COMMIT;

BEGIN TRANSACTION;
OPTIMIZE TABLE t_merge_sync FINAL;
COMMIT;

-- Mutations outside a transaction of a table that used transactions: a rewrite, then one that touches no row.
ALTER TABLE t_merge UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 1;
ALTER TABLE t_merge UPDATE v = 2 WHERE k > 1000000 SETTINGS mutations_sync = 1;

-- The first transaction of the table mutates its parts.
BEGIN TRANSACTION;
ALTER TABLE t_mut UPDATE v = 3 WHERE 1;
COMMIT;

-- A table that never used transactions keeps the fsync settings.
OPTIMIZE TABLE t_plain FINAL;
ALTER TABLE t_plain UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 1;

SYSTEM FLUSH LOGS part_log;

-- The merge syncs the same files as the merge of the table that syncs every merge result, and its directory.
SELECT 'merge', min(a.file_sync = b.file_sync), min(a.directory_sync > 0)
FROM
(
    SELECT part_name, ProfileEvents['FileSync'] AS file_sync, ProfileEvents['DirectorySync'] AS directory_sync
    FROM system.part_log WHERE database = currentDatabase() AND table = 't_merge' AND event_type = 'MergeParts'
) AS a
INNER JOIN
(
    SELECT part_name, ProfileEvents['FileSync'] AS file_sync
    FROM system.part_log WHERE database = currentDatabase() AND table = 't_merge_sync' AND event_type = 'MergeParts'
) AS b USING (part_name);

-- Every file of a mutation result is synced at least once, and its directory.
SELECT l.table, min(l.ProfileEvents['FileSync'] >= p.files), min(l.ProfileEvents['DirectorySync'] > 0)
FROM system.part_log AS l
INNER JOIN system.parts AS p ON p.database = l.database AND p.table = l.table AND p.name = l.part_name
WHERE l.database = currentDatabase() AND l.table IN ('t_merge', 't_mut') AND l.event_type = 'MutatePart'
GROUP BY l.table
ORDER BY l.table;

SELECT event_type, max(ProfileEvents['FileSync']), max(ProfileEvents['DirectorySync'])
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_plain' AND event_type IN ('MergeParts', 'MutatePart')
GROUP BY event_type
ORDER BY event_type;

SELECT 't_merge', count(), sum(v) FROM t_merge;
SELECT 't_mut', count(), sum(v) FROM t_mut;
SELECT 't_plain', count(), sum(v) FROM t_plain;

DROP TABLE t_merge;
DROP TABLE t_merge_sync;
DROP TABLE t_mut;
DROP TABLE t_plain;
