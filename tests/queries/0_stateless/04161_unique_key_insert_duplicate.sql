-- Tags: no-fasttest, no-ordinary-database
-- UNIQUE KEY: an INSERT block that repeats a key keeps one row of it by block order, as if each row came in
-- its own INSERT: `overwrite` keeps the last, `ignore` the first, `abort` refuses the block.
-- no-fasttest: a UNIQUE KEY INSERT writes the dense-index SST, which needs RocksDB.

SET enable_unique_key = 1;
-- Random settings may turn async inserts on; without a wait the checks below would run before the block is written.
SET async_insert = 0;

-- 1. sorted writer: red if the winner follows the sort order (`v`) instead of block order.
DROP TABLE IF EXISTS uk_dup_sorted;
CREATE TABLE uk_dup_sorted (k UInt64, v String)
ENGINE = MergeTree ORDER BY (k, v) UNIQUE KEY (k);

INSERT INTO uk_dup_sorted SETTINGS log_comment = 'overwrite' VALUES (1, 'b'), (2, 'x'), (1, 'a');
SELECT 'sorted_overwrite', k, v FROM uk_dup_sorted ORDER BY k;

ALTER TABLE uk_dup_sorted MODIFY SETTING unique_key_conflict_action = 'ignore';
INSERT INTO uk_dup_sorted SETTINGS log_comment = 'ignore' VALUES (3, 'b'), (3, 'a');
SELECT 'sorted_ignore', k, v FROM uk_dup_sorted ORDER BY k;

-- 2. red if a repeated key's other rows stay in the part.
SELECT 'part_rows', sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'uk_dup_sorted' AND active;

-- 3. red if a later INSERT of the key leaves the winner live.
ALTER TABLE uk_dup_sorted MODIFY SETTING unique_key_conflict_action = 'overwrite';
INSERT INTO uk_dup_sorted SETTINGS log_comment = 'later' VALUES (1, 'z');
SELECT 'later_insert', k, v FROM uk_dup_sorted ORDER BY k;

-- 4. red if an INSERT's removed rows are not counted, or counted for an INSERT that repeats no key.
SYSTEM FLUSH LOGS query_log;
SELECT 'shadowed_rows_event', log_comment, ProfileEvents['UniqueKeyShadowedRowsInBlock'] FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND has(tables, currentDatabase() || '.uk_dup_sorted')
ORDER BY event_time_microseconds;

DROP TABLE uk_dup_sorted;

-- 5. unsorted writer: red if the repeats are refused, or the winner is not chosen by block order.
DROP TABLE IF EXISTS uk_dup_unsorted;
CREATE TABLE uk_dup_unsorted (id UInt64, k UInt64)
ENGINE = MergeTree ORDER BY (id) UNIQUE KEY (k);

INSERT INTO uk_dup_unsorted VALUES (3, 5), (2, 3), (1, 5);
SELECT 'unsorted_overwrite', id, k FROM uk_dup_unsorted ORDER BY k;

DROP TABLE uk_dup_unsorted;

-- 6. abort: red if a repeated key is accepted, or the refused block publishes a part.
DROP TABLE IF EXISTS uk_dup_abort;
CREATE TABLE uk_dup_abort (k UInt64, v String)
ENGINE = MergeTree ORDER BY k UNIQUE KEY (k) SETTINGS unique_key_conflict_action = 'abort';

INSERT INTO uk_dup_abort VALUES (1, 'a'), (1, 'b'); -- { serverError VIOLATED_CONSTRAINT }
SELECT 'abort', count() FROM uk_dup_abort;

DROP TABLE uk_dup_abort;

-- 7. against a live row in another part: red if the block's winner does not replace the live row under
-- `overwrite`, or a block row survives the live row under `ignore`.
DROP TABLE IF EXISTS uk_dup_live;
CREATE TABLE uk_dup_live (k UInt64, v String)
ENGINE = MergeTree ORDER BY k UNIQUE KEY (k);

INSERT INTO uk_dup_live VALUES (1, 'old'), (2, 'old');
INSERT INTO uk_dup_live VALUES (1, 'x'), (1, 'y');
ALTER TABLE uk_dup_live MODIFY SETTING unique_key_conflict_action = 'ignore';
INSERT INTO uk_dup_live VALUES (2, 'x'), (2, 'y'), (3, 'x'), (3, 'y');
SELECT 'live', k, v FROM uk_dup_live ORDER BY k;

DROP TABLE uk_dup_live;
