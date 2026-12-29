-- Tags: no-parallel, no-fasttest, no-replicated-database, no-random-detach
-- Tag no-parallel: enables a server-wide fail point
-- Tag no-replicated-database: a `Replicated` database refuses an `ALTER` inside a transaction
-- Tag no-random-detach: a re-attach reloads the parts and drops the in-memory removal lock and `removal_tid` that the
-- test checks

-- A rollback that cannot clear `removal_tid` must not release the removal lock:
-- that pair leaves the part stamped with a rolled-back TID and unguarded, and the
-- next non-transactional remover then overwrites the stamp.

SET mutations_sync = 1;

DROP TABLE IF EXISTS t_rollback_keeps_removal_lock;

CREATE TABLE t_rollback_keeps_removal_lock (id UInt64, u UInt64)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_rollback_keeps_removal_lock SELECT number, 0 FROM numbers(100);

-- Make the next rollback fail to clear `removal_tid`, the way an I/O error does.
SYSTEM ENABLE FAILPOINT transaction_rollback_reset_removal_tid_fail;

-- The mutation stamps `removal_tid` on the source part `all_1_1_0`.
BEGIN TRANSACTION;
ALTER TABLE t_rollback_keeps_removal_lock UPDATE u = 1 WHERE 1;
ROLLBACK;

SYSTEM DISABLE FAILPOINT transaction_rollback_reset_removal_tid_fail;

SELECT count(), sum(u) FROM t_rollback_keeps_removal_lock;

-- The stamp is still guarded by its lock, so a non-transactional removal of the same
-- part is refused instead of overwriting the stamp.
ALTER TABLE t_rollback_keeps_removal_lock UPDATE u = 2 WHERE 1; -- { serverError UNFINISHED }

SELECT count(), sum(u) FROM t_rollback_keeps_removal_lock;

DROP TABLE t_rollback_keeps_removal_lock;
