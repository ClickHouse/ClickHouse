-- Tags: no-random-merge-tree-settings, no-parallel-replicas
-- no-parallel-replicas: the optimization is disabled when reading from parallel replicas, so the `read_rows`
-- checks would not observe it.

-- A per-block function such as `blockSize` is not stateful, but its result still depends on how the rows reaching
-- it are batched. Skipping leading granules changes the block boundaries the offset step passes on, so the
-- OFFSET-skip read-in-order optimization must bail out on any function that is not deterministic within the
-- query, not only on stateful ones. Every query below must return the same values with the optimization enabled
-- and disabled, and the enabled run must read as many rows as the disabled one.

DROP TABLE IF EXISTS t_skip_offset_per_block;
CREATE TABLE t_skip_offset_per_block (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_skip_offset_per_block SELECT number FROM numbers(10);

SET optimize_read_in_order = 1, log_queries = 1;

-- `max_block_size` is pinned per query rather than for the whole session on purpose: the `system.query_log` scan
-- at the end of the test would otherwise also run with a block size of one row, which makes it take minutes.

SELECT 'blockSize under LIMIT/OFFSET, disabled';
SELECT k, blockSize() AS s FROM t_skip_offset_per_block ORDER BY k LIMIT 2 OFFSET 3 /* marker: block_size_disabled */
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 1;
SELECT 'blockSize under LIMIT/OFFSET, enabled';
SELECT k, blockSize() AS s FROM t_skip_offset_per_block ORDER BY k LIMIT 2 OFFSET 3 /* marker: block_size_enabled */
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 1;

SELECT 'blockSize under a pure OFFSET, disabled';
SELECT k, s FROM (SELECT k, blockSize() AS s FROM t_skip_offset_per_block ORDER BY k) OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 1;
SELECT 'blockSize under a pure OFFSET, enabled';
SELECT k, s FROM (SELECT k, blockSize() AS s FROM t_skip_offset_per_block ORDER BY k) OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 1;

SELECT 'plain projection, enabled';
SELECT k FROM t_skip_offset_per_block ORDER BY k LIMIT 2 OFFSET 3 /* marker: plain_enabled */
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 1;

SYSTEM FLUSH LOGS query_log;

SELECT 'read_rows per query';
SELECT extract(query, 'marker: (\\w+)') AS marker, read_rows FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE '%marker: %' AND query NOT LIKE '%system.query_log%'
ORDER BY event_time_microseconds;

DROP TABLE t_skip_offset_per_block;

-- The default of a column added after the data was written is computed by the reader, on the blocks it reads, so
-- it is not in any step above the read.
DROP TABLE IF EXISTS t_skip_offset_missing_default;
CREATE TABLE t_skip_offset_missing_default (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_skip_offset_missing_default SELECT number FROM numbers(10);
ALTER TABLE t_skip_offset_missing_default ADD COLUMN n UInt64 DEFAULT rowNumberInBlock();

SELECT 'missing default, disabled';
SELECT k, n FROM t_skip_offset_missing_default ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;
SELECT 'missing default, enabled';
SELECT k, n FROM t_skip_offset_missing_default ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;

-- A default that reads another missing column with such a default.
ALTER TABLE t_skip_offset_missing_default ADD COLUMN m UInt64 DEFAULT n + 1;
SELECT 'transitive missing default, disabled';
SELECT k, m FROM t_skip_offset_missing_default ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;
SELECT 'transitive missing default, enabled';
SELECT k, m FROM t_skip_offset_missing_default ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;

DROP TABLE t_skip_offset_missing_default;

-- A pending `DROP COLUMN` or `CLEAR COLUMN` makes the reader compute the default of a column the part still has.
DROP TABLE IF EXISTS t_skip_offset_pending_drop;
CREATE TABLE t_skip_offset_pending_drop (k UInt64, n UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_skip_offset_pending_drop SELECT number, number FROM numbers(10);
SYSTEM STOP MERGES t_skip_offset_pending_drop;
ALTER TABLE t_skip_offset_pending_drop DROP COLUMN n SETTINGS alter_sync = 0;
ALTER TABLE t_skip_offset_pending_drop ADD COLUMN n UInt64 DEFAULT rowNumberInBlock();

SELECT 'pending drop, disabled';
SELECT k, n FROM t_skip_offset_pending_drop ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;
SELECT 'pending drop, enabled';
SELECT k, n FROM t_skip_offset_pending_drop ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;

DROP TABLE t_skip_offset_pending_drop;

DROP TABLE IF EXISTS t_skip_offset_pending_clear;
CREATE TABLE t_skip_offset_pending_clear (k UInt64, n UInt64 DEFAULT rowNumberInBlock()) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_skip_offset_pending_clear SELECT number, number + 100 FROM numbers(10);
SYSTEM STOP MERGES t_skip_offset_pending_clear;
ALTER TABLE t_skip_offset_pending_clear CLEAR COLUMN n SETTINGS alter_sync = 0;

SELECT 'pending clear, disabled';
SELECT k, n FROM t_skip_offset_pending_clear ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;
SELECT 'pending clear, enabled';
SELECT k, n FROM t_skip_offset_pending_clear ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;

DROP TABLE t_skip_offset_pending_clear;

-- A part that stores the column in another type is converted by the reader, which replaces the `NULL`s with the
-- default. Without applying mutations on the fly, the pending conversion is not in the mutations snapshot.
DROP TABLE IF EXISTS t_skip_offset_pending_conversion;
CREATE TABLE t_skip_offset_pending_conversion (k UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, index_granularity_bytes = 0;
INSERT INTO t_skip_offset_pending_conversion SELECT number, NULL FROM numbers(10);
SYSTEM STOP MERGES t_skip_offset_pending_conversion;
ALTER TABLE t_skip_offset_pending_conversion MODIFY COLUMN n UInt64 DEFAULT rowNumberInBlock() SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'pending conversion, disabled';
SELECT k, n FROM t_skip_offset_pending_conversion ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0, apply_mutations_on_fly = 0, apply_patch_parts = 0;
SELECT 'pending conversion, enabled';
SELECT k, n FROM t_skip_offset_pending_conversion ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0, apply_mutations_on_fly = 0, apply_patch_parts = 0;

-- A killed conversion leaves the old type in the part without any pending mutation.
KILL MUTATION WHERE database = currentDatabase() AND table = 't_skip_offset_pending_conversion' SYNC FORMAT Null;

SELECT 'killed conversion, disabled';
SELECT k, n FROM t_skip_offset_pending_conversion ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 0, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;
SELECT 'killed conversion, enabled';
SELECT k, n FROM t_skip_offset_pending_conversion ORDER BY k OFFSET 3
SETTINGS query_plan_optimize_read_in_order_skip_offset = 1, max_threads = 1, max_block_size = 10, preferred_block_size_bytes = 0;

DROP TABLE t_skip_offset_pending_conversion;
