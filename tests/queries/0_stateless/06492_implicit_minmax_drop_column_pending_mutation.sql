-- An implicit min-max index on a column with a `DEFAULT` must not make every pending mutation
-- block `DROP COLUMN` of that column: the `DROP COLUMN` drops the implicit index too.

DROP TABLE IF EXISTS t_implicit_drop;

CREATE TABLE t_implicit_drop (a UInt8, b UInt8, h UInt64 DEFAULT 0, i UInt64 DEFAULT 0, j UInt64 DEFAULT 0)
ENGINE = MergeTree ORDER BY a
SETTINGS add_minmax_index_for_numeric_columns = 1;

INSERT INTO t_implicit_drop (a, b) SELECT number, number FROM numbers(100);

SYSTEM STOP MERGES t_implicit_drop;

-- A pending mutation that does not read `h`.
ALTER TABLE t_implicit_drop UPDATE i = 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_implicit_drop DROP COLUMN h SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_implicit_drop' ORDER BY name;
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_implicit_drop' ORDER BY name;

-- A pending mutation that reads `j` still blocks dropping `j`.
ALTER TABLE t_implicit_drop UPDATE i = j WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_implicit_drop DROP COLUMN j SETTINGS alter_sync = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }

SYSTEM START MERGES t_implicit_drop;
DROP TABLE t_implicit_drop;

-- The same for the dotted members of a group dropped by its prefix.
DROP TABLE IF EXISTS t_implicit_drop_group;

CREATE TABLE t_implicit_drop_group (a UInt8, i UInt64 DEFAULT 0, `n.x` UInt64 DEFAULT 0, `n.y` UInt64 DEFAULT 0, `m.x` UInt64 DEFAULT 0)
ENGINE = MergeTree ORDER BY a
SETTINGS add_minmax_index_for_numeric_columns = 1;

INSERT INTO t_implicit_drop_group (a) SELECT number FROM numbers(100);

SYSTEM STOP MERGES t_implicit_drop_group;

ALTER TABLE t_implicit_drop_group UPDATE i = 1 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_implicit_drop_group DROP COLUMN n SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_implicit_drop_group' ORDER BY name;
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_implicit_drop_group' ORDER BY name;

-- A pending mutation that reads `m.x` still blocks dropping `m`.
ALTER TABLE t_implicit_drop_group UPDATE i = `m.x` WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_implicit_drop_group DROP COLUMN m SETTINGS alter_sync = 0, mutations_sync = 0; -- { serverError BAD_ARGUMENTS }

SYSTEM START MERGES t_implicit_drop_group;
DROP TABLE t_implicit_drop_group;
