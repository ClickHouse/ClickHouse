-- Tags: no-ordinary-database, no-fasttest, no-shared-merge-tree
-- no-shared-merge-tree: the deduplication log under test is the one of a non-replicated MergeTree.
-- A rolled back INSERT does not stay in the deduplication log: a retry of its token inserts its rows.

SET async_insert = 0;
-- `COMMIT` returns before a new transaction can see the commit; the next transaction reads it.
SET wait_changes_become_visible_after_commit_mode = 'wait_visible';

DROP TABLE IF EXISTS t_rollback_dedup;
CREATE TABLE t_rollback_dedup (n Int64) ENGINE = MergeTree ORDER BY n
    SETTINGS non_replicated_deduplication_window = 100;

-- 1. rolled back: red if the retry is deduplicated against the rolled back part (`after_retry` 0).
BEGIN TRANSACTION;
INSERT INTO t_rollback_dedup SETTINGS insert_deduplication_token = 'A' VALUES (1);
ROLLBACK;
INSERT INTO t_rollback_dedup SETTINGS insert_deduplication_token = 'A' VALUES (1);
SELECT 'after_retry', count() FROM t_rollback_dedup;

-- 2. committed: red if a replay of a committed token inserts its rows again (`after_replay` 3).
BEGIN TRANSACTION;
INSERT INTO t_rollback_dedup SETTINGS insert_deduplication_token = 'B' VALUES (2);
COMMIT;
INSERT INTO t_rollback_dedup SETTINGS insert_deduplication_token = 'B' VALUES (2);
SELECT 'after_replay', count() FROM t_rollback_dedup;

-- 3. rolled back merge: red if the rollback of a merged part drops the entries of its committed sources
-- (`after_merge_replay` 3).
BEGIN TRANSACTION;
OPTIMIZE TABLE t_rollback_dedup FINAL;
ROLLBACK;
INSERT INTO t_rollback_dedup SETTINGS insert_deduplication_token = 'B' VALUES (2);
SELECT 'after_merge_replay', count() FROM t_rollback_dedup;

DROP TABLE t_rollback_dedup;

-- 4. rolled back merge of a single part: red if the rollback drops the entries of its committed source, which has
-- the same block range (`after_single_part_merge_replay` 2).
DROP TABLE IF EXISTS t_rollback_dedup_single;
CREATE TABLE t_rollback_dedup_single (n Int64) ENGINE = MergeTree ORDER BY n
    SETTINGS non_replicated_deduplication_window = 100;
INSERT INTO t_rollback_dedup_single SETTINGS insert_deduplication_token = 'C' VALUES (3);
BEGIN TRANSACTION;
OPTIMIZE TABLE t_rollback_dedup_single FINAL;
ROLLBACK;
INSERT INTO t_rollback_dedup_single SETTINGS insert_deduplication_token = 'C' VALUES (3);
SELECT 'after_single_part_merge_replay', count() FROM t_rollback_dedup_single;
DROP TABLE t_rollback_dedup_single;

-- 5. rolled back INSERT into a ReplacingMergeTree with `optimize_on_insert`, which writes the part at level 1:
-- red if the retry is deduplicated against the rolled back part (`replacing_after_retry` 0).
DROP TABLE IF EXISTS t_rollback_dedup_replacing;
CREATE TABLE t_rollback_dedup_replacing (n Int64) ENGINE = ReplacingMergeTree ORDER BY n
    SETTINGS non_replicated_deduplication_window = 100;
BEGIN TRANSACTION;
INSERT INTO t_rollback_dedup_replacing SETTINGS insert_deduplication_token = 'D', optimize_on_insert = 1 VALUES (4);
ROLLBACK;
INSERT INTO t_rollback_dedup_replacing SETTINGS insert_deduplication_token = 'D', optimize_on_insert = 1 VALUES (4);
SELECT 'replacing_after_retry', count() FROM t_rollback_dedup_replacing;
DROP TABLE t_rollback_dedup_replacing;
