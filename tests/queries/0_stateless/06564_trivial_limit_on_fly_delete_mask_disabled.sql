-- Tags: no-replicated-database, no-shared-catalog
-- A pending lightweight delete (`lightweight_delete_mode = 'alter_update'`) or `ALTER DELETE` applied on the fly
-- filters rows out even with `apply_deleted_mask = 0`, so `ReadFromMergeTree` must not reduce the block size to the
-- trivial LIMIT: with one-row blocks `SELECT ... LIMIT 1` scanned the deleted prefix row by row (#70212).

SET max_insert_block_size = 20000000, min_insert_block_size_rows = 20000000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

DROP TABLE IF EXISTS t_trivial_limit_on_fly_mask_disabled;

CREATE TABLE t_trivial_limit_on_fly_mask_disabled (x UInt64)
ENGINE = MergeTree ORDER BY x;

SYSTEM STOP MERGES t_trivial_limit_on_fly_mask_disabled;
INSERT INTO t_trivial_limit_on_fly_mask_disabled SELECT 1 FROM numbers(10000000);
INSERT INTO t_trivial_limit_on_fly_mask_disabled SELECT 2 FROM numbers(3);

DELETE FROM t_trivial_limit_on_fly_mask_disabled WHERE x = 1
SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 0;

SELECT x FROM t_trivial_limit_on_fly_mask_disabled LIMIT 1
SETTINGS apply_mutations_on_fly = 1, apply_deleted_mask = 0, max_threads = 1, max_execution_time = 5, timeout_overflow_mode = 'throw';

KILL MUTATION WHERE database = currentDatabase() AND table = 't_trivial_limit_on_fly_mask_disabled' SYNC FORMAT Null;

ALTER TABLE t_trivial_limit_on_fly_mask_disabled DELETE WHERE x = 1 SETTINGS mutations_sync = 0;

SELECT x FROM t_trivial_limit_on_fly_mask_disabled LIMIT 1
SETTINGS apply_mutations_on_fly = 1, max_threads = 1, max_execution_time = 5, timeout_overflow_mode = 'throw';

DROP TABLE t_trivial_limit_on_fly_mask_disabled;
