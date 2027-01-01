-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- A pending MATERIALIZE INDEX whose WHERE reads a DEFAULT column must keep its source
-- column protected from a later CLEAR COLUMN. The read guard also expands the default's
-- dependencies, so clearing b cannot change the values consumed by the earlier mutation.

SET allow_experimental_partial_skip_indexes = 1;
SET alter_sync = 0;

DROP TABLE IF EXISTS t_clear_default_dependency;
CREATE TABLE t_clear_default_dependency (id UInt64, b UInt32, x UInt64)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_clear_default_dependency VALUES (1, 5, 0);
ALTER TABLE t_clear_default_dependency ADD COLUMN d UInt32 DEFAULT b * 2;
ALTER TABLE t_clear_default_dependency ADD INDEX i id TYPE minmax WHERE d > 0;
SYSTEM STOP MERGES t_clear_default_dependency;
ALTER TABLE t_clear_default_dependency MATERIALIZE INDEX i SETTINGS mutations_sync = 0;
SELECT 'pending materialization';
SELECT count() > 0 FROM system.mutations
WHERE database = currentDatabase() AND table = 't_clear_default_dependency' AND NOT is_done;
SELECT 'clear must be rejected';
ALTER TABLE t_clear_default_dependency CLEAR COLUMN b SETTINGS mutations_sync = 0; -- { serverError BAD_ARGUMENTS }
SELECT 'pending mutation remains';
SELECT count() > 0 FROM system.mutations
WHERE database = currentDatabase() AND table = 't_clear_default_dependency' AND NOT is_done;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_clear_default_dependency' AND NOT is_done SYNC FORMAT Null;
SYSTEM START MERGES t_clear_default_dependency;
SELECT 'mutation killed';
SELECT count() = 0 FROM system.mutations
WHERE database = currentDatabase() AND table = 't_clear_default_dependency' AND NOT is_done;
DROP TABLE t_clear_default_dependency;
