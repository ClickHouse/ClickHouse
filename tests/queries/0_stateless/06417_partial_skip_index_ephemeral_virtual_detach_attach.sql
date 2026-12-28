-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- An index over an ephemeral virtual column (_part) is rejected at ALTER time, so it is never
-- persisted and DETACH/ATTACH always reloads the table; a persistent virtual column
-- (_block_number) is still accepted and survives DETACH/ATTACH.

SET allow_experimental_partial_skip_indexes = 1;

SELECT 'Ephemeral virtual column is rejected';
DROP TABLE IF EXISTS t_ephemeral_virtual;
CREATE TABLE t_ephemeral_virtual (x UInt64) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_ephemeral_virtual ADD INDEX i _part TYPE minmax; -- { serverError 47 }
SELECT count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_ephemeral_virtual';
DETACH TABLE t_ephemeral_virtual;
ATTACH TABLE t_ephemeral_virtual;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_ephemeral_virtual';

SELECT 'Persistent virtual column control';
DROP TABLE IF EXISTS t_persistent_virtual;
CREATE TABLE t_persistent_virtual (x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS enable_block_number_column = 1;
ALTER TABLE t_persistent_virtual ADD INDEX i x TYPE minmax WHERE _block_number = 0;
INSERT INTO t_persistent_virtual VALUES (1), (2);
DETACH TABLE t_persistent_virtual;
ATTACH TABLE t_persistent_virtual;
SELECT count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_persistent_virtual';
SELECT count() FROM t_persistent_virtual;

DROP TABLE t_ephemeral_virtual;
DROP TABLE t_persistent_virtual;