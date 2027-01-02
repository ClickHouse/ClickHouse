-- Tags: no-replicated-database, no-shared-catalog
-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/70212
-- The trivial LIMIT optimization reads blocks of `LIMIT + OFFSET` rows. When the parts have
-- lightweight deletes, the masked rows do not count towards the LIMIT, so with one-row blocks
-- `SELECT ... LIMIT 1` scanned a large deleted prefix row by row, taking tens of seconds here.
-- `ReadFromMergeTree` skips the block size reduction for such parts, and the query takes milliseconds.

SET max_insert_block_size = 20000000, min_insert_block_size_rows = 20000000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

DROP TABLE IF EXISTS t_trivial_limit_lwd;
DROP TABLE IF EXISTS t_trivial_limit_lwd_on_fly;

CREATE TABLE t_trivial_limit_lwd (x UInt32)
ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

-- One large part, almost entirely deleted.
INSERT INTO t_trivial_limit_lwd SELECT 1 FROM numbers(10000000);
INSERT INTO t_trivial_limit_lwd SELECT 2 FROM numbers(3);
DELETE FROM t_trivial_limit_lwd WHERE x = 1 SETTINGS lightweight_deletes_sync = 2;

SELECT x FROM t_trivial_limit_lwd LIMIT 1 SETTINGS enable_analyzer = 1, max_execution_time = 5, timeout_overflow_mode = 'throw';
SELECT x FROM t_trivial_limit_lwd LIMIT 1 SETTINGS enable_analyzer = 0, max_execution_time = 5, timeout_overflow_mode = 'throw';
SELECT count(), min(x) FROM (SELECT x FROM t_trivial_limit_lwd LIMIT 1 OFFSET 1 SETTINGS max_execution_time = 5, timeout_overflow_mode = 'throw');

DROP TABLE t_trivial_limit_lwd;

-- A lightweight delete that is visible only through on-fly mutations.
CREATE TABLE t_trivial_limit_lwd_on_fly (id UInt64)
ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES t_trivial_limit_lwd_on_fly;
INSERT INTO t_trivial_limit_lwd_on_fly SELECT number FROM numbers(100000);
DELETE FROM t_trivial_limit_lwd_on_fly WHERE id % 2 = 0 SETTINGS lightweight_deletes_sync = 0;

SELECT id % 2 FROM t_trivial_limit_lwd_on_fly LIMIT 3 SETTINGS apply_mutations_on_fly = 1;
SELECT count() FROM (SELECT * FROM t_trivial_limit_lwd_on_fly LIMIT 5 OFFSET 5 SETTINGS apply_mutations_on_fly = 1);

DROP TABLE t_trivial_limit_lwd_on_fly;
