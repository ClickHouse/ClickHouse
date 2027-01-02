-- Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
-- no-parallel: the failpoint cancels every merge on the server that reaches the finalization of its part.
-- no-fasttest: failpoints are not available in the fast test build.
-- no-replicated-database, no-shared-merge-tree: OPTIMIZE must run the merge itself and report its error.

-- A merge that is cancelled while it finalizes the files of a Wide part (for example by `MergeList::cancelAll`
-- on server shutdown) is aborted, and the source part stays.

DROP TABLE IF EXISTS t_cancel_finalizing_merge;
CREATE TABLE t_cancel_finalizing_merge (k UInt64, v String)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 0;

INSERT INTO t_cancel_finalizing_merge SELECT number, toString(number) FROM numbers(10) SETTINGS max_block_size = 65536, max_insert_threads = 1;

SYSTEM ENABLE FAILPOINT merge_task_cancel_before_finalize_part;
OPTIMIZE TABLE t_cancel_finalizing_merge FINAL; -- { serverError ABORTED }
SYSTEM DISABLE FAILPOINT merge_task_cancel_before_finalize_part;

SELECT name, part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_cancel_finalizing_merge' AND active;
SELECT count(), sum(k) FROM t_cancel_finalizing_merge;

DROP TABLE t_cancel_finalizing_merge;
