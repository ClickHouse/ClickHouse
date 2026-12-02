-- Tags: no-parallel, no-fasttest, no-shared-merge-tree
-- no-parallel: the fail point fails the part commit of every MergeTree INSERT on the server.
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
