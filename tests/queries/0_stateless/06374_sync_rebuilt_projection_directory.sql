-- Tags: no-ordinary-database, no-replicated-database, no-object-storage, no-shared-merge-tree
-- Transactions require an Atomic database and local MergeTree parts with directory sync support.

DROP TABLE IF EXISTS t_projection_sync;
DROP TABLE IF EXISTS t_no_projection_sync;

CREATE TABLE t_projection_sync (id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS fsync_after_insert = 0, fsync_part_directory = 0,
         min_rows_to_fsync_after_merge = 0, min_compressed_bytes_to_fsync_after_merge = 0,
         min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
         materialize_projections_on_merge = 1;
CREATE TABLE t_no_projection_sync AS t_projection_sync;

INSERT INTO t_projection_sync SELECT number, number % 10, number FROM numbers(1000);
INSERT INTO t_projection_sync SELECT number, number % 10, number FROM numbers(1000, 1000);
INSERT INTO t_no_projection_sync SELECT number, number % 10, number FROM numbers(1000);
INSERT INTO t_no_projection_sync SELECT number, number % 10, number FROM numbers(1000, 1000);

-- Both source parts lack the projection, so the merge must rebuild it from the parent rows.
ALTER TABLE t_projection_sync ADD PROJECTION pr (SELECT k, sum(v) GROUP BY k);
BEGIN TRANSACTION;
OPTIMIZE TABLE t_projection_sync FINAL;
COMMIT;
BEGIN TRANSACTION;
OPTIMIZE TABLE t_no_projection_sync FINAL;
COMMIT;

SYSTEM FLUSH LOGS part_log;

-- The projection directory needs its own sync in addition to those of the plain merge.
SELECT
    maxIf(ProfileEvents['RebuiltProjections'], table = 't_projection_sync'),
    maxIf(ProfileEvents['DirectorySync'], table = 't_projection_sync') >
        maxIf(ProfileEvents['DirectorySync'], table = 't_no_projection_sync')
FROM system.part_log
WHERE database = currentDatabase() AND table IN ('t_projection_sync', 't_no_projection_sync') AND event_type = 'MergeParts';

DROP TABLE t_projection_sync;
DROP TABLE t_no_projection_sync;
