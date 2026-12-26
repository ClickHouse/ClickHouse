-- Tags: no-parallel, no-fasttest, no-object-storage
-- Tag no-parallel: the failpoint is system-global, it fails the deferred fsync of every insert with `fsync_after_insert` in the server
-- Tag no-fasttest: tests that enable a failpoint run alone, so they are kept out of the fast test
-- Tag no-object-storage: fsync is not applicable to object storage

-- After a reload of the table, the deduplication log has no open writer: the writer for an unfinished log is opened
-- lazily on the first written record (see the comment in `MergeTreeDeduplicationLog::load`). An insert with
-- `deduplicate_insert = 'disable'` writes no record either, so when the fsync of its part fails, the part is removed
-- from the log and the removal is synced while the log still has no writer. The removal must succeed on that path,
-- and the records loaded from the log must survive it, so a repeated insert of an earlier block is still deduplicated.
-- Behaviour source: the comments of `MergeTreeDeduplicationLog::dropPart` and `StorageMergeTree::detachPartAfterFailedFsync`.

DROP TABLE IF EXISTS t_dedup_log_without_writer;

CREATE TABLE t_dedup_log_without_writer (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS fsync_after_insert = 1, group_fsync_before_insert_finish = 1, non_replicated_deduplication_window = 100, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_dedup_log_without_writer SETTINGS deduplicate_insert = 'enable' VALUES (1, 1);
SELECT count(), sum(v) FROM t_dedup_log_without_writer;

-- The log holds one record and is far from the rotation threshold, so the reloaded table reopens it only on the next
-- written record.
DETACH TABLE t_dedup_log_without_writer;
ATTACH TABLE t_dedup_log_without_writer;

SYSTEM ENABLE FAILPOINT parallel_sync_paths_fail_fsync;
INSERT INTO t_dedup_log_without_writer SETTINGS deduplicate_insert = 'disable' VALUES (2, 2); -- { serverError CANNOT_FSYNC }
SYSTEM DISABLE ALL FAILPOINTS;

-- The part that failed to sync is detached, so only the first row is left in the table.
SELECT count(), sum(v) FROM t_dedup_log_without_writer;
SELECT count(), any(reason) FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_dedup_log_without_writer';

-- The log is still usable after the removal: the record loaded from it deduplicates a repeated insert of the first block.
INSERT INTO t_dedup_log_without_writer SETTINGS deduplicate_insert = 'enable' VALUES (1, 1);
SELECT count(), sum(v) FROM t_dedup_log_without_writer;

-- A new block is still accepted.
INSERT INTO t_dedup_log_without_writer SETTINGS deduplicate_insert = 'enable' VALUES (3, 3);
SELECT count(), sum(v) FROM t_dedup_log_without_writer;

DROP TABLE t_dedup_log_without_writer;
