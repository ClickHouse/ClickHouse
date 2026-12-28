-- Tags: no-parallel, no-fasttest, no-object-storage, no-ordinary-database, no-replicated-database, no-shared-merge-tree
-- Tag no-parallel: the failpoint below is system-global and fails the deferred fsync of every table in the server
-- Tag no-fasttest: a test that enables a failpoint runs alone, so it is kept out of the fast test
-- Tag no-object-storage: object storage does not fsync files, so no part of such a table is synced at all
-- Tag no-ordinary-database: transactions need an Atomic database
-- Tag no-replicated-database: a Replicated database runs OPTIMIZE in its own context, so the merge loses the transaction
-- Tag no-shared-merge-tree: the deferred insert fsync and transactions are implemented by MergeTree

-- `DeferredPartsSync` (see the class comment in src/Storages/MergeTree/DeferredPartsSync.h) fsyncs the files
-- of parts that are already committed: the parts of an insert with `group_fsync_before_insert_finish` after
-- the commit of the insert, and a merged part whose commit records the removal of its source parts, which is
-- what a merge inside a transaction does (issue #144151). It walks the part directory recursively.

DROP TABLE IF EXISTS t_sync_proj;
DROP TABLE IF EXISTS t_sync_commit;

-- 1. A part with a projection. The recursive walk of its directory visits the directory of the projection,
-- which is not a file to fsync, so the walk skips it and syncs only the files. The insert still commits,
-- and the part and its projection stay readable.

CREATE TABLE t_sync_proj (k UInt64, v UInt64, PROJECTION p (SELECT v, count() GROUP BY v))
ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 1, group_fsync_before_insert_finish = 1, min_bytes_for_full_part_storage = 0;

INSERT INTO t_sync_proj SELECT number, number % 3 FROM numbers(100);

SELECT count(), sum(v) FROM t_sync_proj;
SELECT v, count() FROM t_sync_proj GROUP BY v ORDER BY v
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- 2. The commit of a merge syncs the merged part without a handler for the parts that failed to sync: an
-- insert detaches such a part, but a merge only rethrows the error of the fsync. So a merge whose fsync
-- fails is not committed, and the table keeps both source parts with all of their rows.
-- `max_bytes_to_merge_at_max_space_in_pool = 1` leaves `OPTIMIZE` as the only merger.

CREATE TABLE t_sync_commit (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 0, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_full_part_storage = 0;

INSERT INTO t_sync_commit SELECT number, 1 FROM numbers(100);
INSERT INTO t_sync_commit SELECT number + 100, 1 FROM numbers(100);

SELECT count(), sum(v) FROM t_sync_commit;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_sync_commit' AND active;

SYSTEM ENABLE FAILPOINT `parallel_sync_paths_fail_fsync`;
OPTIMIZE TABLE t_sync_commit FINAL SETTINGS implicit_transaction = 1, optimize_throw_if_noop = 1; -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE ALL FAILPOINTS;

SELECT count(), sum(v) FROM t_sync_commit;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_sync_commit' AND active;

DROP TABLE t_sync_proj;
DROP TABLE t_sync_commit;
