-- Tags: no-replicated-database
-- Tag no-replicated-database: the test needs a mutation between other `ALTER` commands of one query, which `Replicated` databases prohibit.

-- An `ALTER` query is executed as segments of consecutive commands of the same kind, and each segment is committed
-- before the next one runs. A reference in a `DEFAULT` written inside a tuple element is to an independent column with
-- a dotted name only if the table has that column once the segment of the command is committed: a later segment may
-- fail, and then the committed default would refer to a column that does not exist.

DROP TABLE IF EXISTS t_tuple_default_segment_commit;
CREATE TABLE t_tuple_default_segment_commit (id UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;

-- The column `c.a` is added only by a segment after the mutation, so `c.a` is the element `a` of `c` itself.
ALTER TABLE t_tuple_default_segment_commit
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`),
    UPDATE id = id WHERE 0,
    ADD COLUMN `c.a` UInt8; -- { serverError BAD_ARGUMENTS }

-- The same, when the mutation would fail after the first segment is committed.
ALTER TABLE t_tuple_default_segment_commit
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`),
    UPDATE nonexistent = 1 WHERE 1,
    ADD COLUMN `c.a` UInt8; -- { serverError BAD_ARGUMENTS }

-- Nothing is committed.
SELECT name, type, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_tuple_default_segment_commit' ORDER BY position;
INSERT INTO t_tuple_default_segment_commit (id) VALUES (1);
SELECT id, c FROM t_tuple_default_segment_commit ORDER BY id;

-- Within one segment, the column added by a later command is there when the segment is committed.
ALTER TABLE t_tuple_default_segment_commit
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`),
    ADD COLUMN `c.a` UInt8;
INSERT INTO t_tuple_default_segment_commit (id, `c.a`) VALUES (2, 7);
SELECT id, c, `c.a` FROM t_tuple_default_segment_commit ORDER BY id;

-- A column added by an earlier segment is there as well.
DROP TABLE t_tuple_default_segment_commit;
CREATE TABLE t_tuple_default_segment_commit (id UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;
ALTER TABLE t_tuple_default_segment_commit
    ADD COLUMN `c.a` UInt8,
    UPDATE id = id WHERE 0,
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`);
INSERT INTO t_tuple_default_segment_commit (id, `c.a`) VALUES (3, 9);
SELECT id, c, `c.a` FROM t_tuple_default_segment_commit ORDER BY id;

DROP TABLE t_tuple_default_segment_commit;
