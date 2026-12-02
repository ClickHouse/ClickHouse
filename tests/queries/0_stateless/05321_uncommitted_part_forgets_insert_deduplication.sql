-- Tags: no-parallel, no-fasttest, no-shared-merge-tree
-- no-parallel: the fail points fail the part commit of every MergeTree INSERT on the server.
-- no-shared-merge-tree: the deduplication log under test is the one of a non-replicated MergeTree.
-- An INSERT whose part fails to commit does not stay in the deduplication log: a retry of its token inserts its rows.

SET async_insert = 0;

DROP TABLE IF EXISTS t_uncommitted_dedup;
CREATE TABLE t_uncommitted_dedup (n Int64) ENGINE = MergeTree ORDER BY n
    SETTINGS non_replicated_deduplication_window = 100;

-- Red if the retry is deduplicated against the part that failed to commit (`after_retry` 0).
SYSTEM ENABLE FAILPOINT merge_tree_sink_throw_before_transaction_commit;
INSERT INTO t_uncommitted_dedup SETTINGS insert_deduplication_token = 'A' VALUES (1); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT merge_tree_sink_throw_before_transaction_commit;
INSERT INTO t_uncommitted_dedup SETTINGS insert_deduplication_token = 'A' VALUES (1);
SELECT 'after_retry', count() FROM t_uncommitted_dedup;

-- Red if the replay of the committed retry inserts its rows again (`after_replay` 2).
INSERT INTO t_uncommitted_dedup SETTINGS insert_deduplication_token = 'A' VALUES (1);
SELECT 'after_replay', count() FROM t_uncommitted_dedup;

DROP TABLE t_uncommitted_dedup;

-- Two async inserts flushed together make one part with two block ids, and the deduplication log fails after
-- writing the first of them. Neither insert stays in the log, so a retry of both inserts both of their rows.
SET async_insert = 1, wait_for_async_insert = 0, async_insert_deduplicate = 1, deduplicate_insert = 'enable',
    async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 600000, async_insert_busy_timeout_max_ms = 600000;

CREATE TABLE t_uncommitted_dedup (n Int64) ENGINE = MergeTree ORDER BY n
    SETTINGS non_replicated_deduplication_window = 100;

-- Red if one of the retried inserts is deduplicated against the part that was never added (`async_after_retry` 1).
INSERT INTO t_uncommitted_dedup VALUES (1);
INSERT INTO t_uncommitted_dedup VALUES (2);
SYSTEM ENABLE FAILPOINT deduplication_log_throw_after_first_added_record;
SYSTEM FLUSH ASYNC INSERT QUEUE t_uncommitted_dedup;
SYSTEM DISABLE FAILPOINT deduplication_log_throw_after_first_added_record;
INSERT INTO t_uncommitted_dedup VALUES (1);
INSERT INTO t_uncommitted_dedup VALUES (2);
SYSTEM FLUSH ASYNC INSERT QUEUE t_uncommitted_dedup;
SELECT 'async_after_retry', count() FROM t_uncommitted_dedup;

-- Red if the log loaded on ATTACH brings back the block id written before the failure (`async_after_reload` 3).
INSERT INTO t_uncommitted_dedup VALUES (3);
INSERT INTO t_uncommitted_dedup VALUES (4);
SYSTEM ENABLE FAILPOINT deduplication_log_throw_after_first_added_record;
SYSTEM FLUSH ASYNC INSERT QUEUE t_uncommitted_dedup;
SYSTEM DISABLE FAILPOINT deduplication_log_throw_after_first_added_record;
DETACH TABLE t_uncommitted_dedup;
ATTACH TABLE t_uncommitted_dedup;
INSERT INTO t_uncommitted_dedup VALUES (3);
INSERT INTO t_uncommitted_dedup VALUES (4);
SYSTEM FLUSH ASYNC INSERT QUEUE t_uncommitted_dedup;
SELECT 'async_after_reload', count() FROM t_uncommitted_dedup;

DROP TABLE t_uncommitted_dedup;
