-- Tags: no-ordinary-database, no-shared-merge-tree, no-async-insert
-- A transactional INSERT asks for the CSN of its own transaction for every part it writes; the transaction is running,
-- so the answer must not read Keeper. Red if the INSERT issues any Keeper list request (`ZooKeeperList` > 0).
-- no-ordinary-database: transactions need an Atomic database. no-shared-merge-tree: shared tables list Keeper nodes
-- for their own work. no-async-insert: an async insert inside a transaction throws.

DROP TABLE IF EXISTS t_own_txn_csn;
CREATE TABLE t_own_txn_csn (x UInt64) ENGINE = MergeTree ORDER BY x;

BEGIN TRANSACTION;
-- 2 blocks of 32 rows, one part each.
INSERT INTO t_own_txn_csn SELECT number FROM numbers(64)
SETTINGS max_block_size = 32, min_insert_block_size_rows = 32, min_insert_block_size_bytes = 0;
COMMIT;

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['MergeTreeDataWriterBlocks'] AS blocks, ProfileEvents['ZooKeeperList'] AS keeper_lists
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND query_kind = 'Insert';

DROP TABLE t_own_txn_csn;
