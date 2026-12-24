-- An element default references a subcolumn of an omitted column without a default:
-- the column is filled with the default value of its type, and the subcolumn is read from it.
DROP TABLE IF EXISTS t_generated_parent;
CREATE TABLE t_generated_parent
(
    id UInt8,
    source Tuple(a UInt8),
    c Tuple(b UInt8 DEFAULT source.a)
) ENGINE = Memory;
INSERT INTO t_generated_parent (id) VALUES (1);
INSERT INTO t_generated_parent (id, source) VALUES (2, tuple(5));
SELECT * FROM t_generated_parent ORDER BY id;
DROP TABLE t_generated_parent;

-- The same with a dotted name of the parent and `MergeTree`.
CREATE TABLE t_generated_parent
(
    id UInt8,
    `p.q` Tuple(a UInt8),
    c Tuple(b UInt8 DEFAULT `p.q.a`)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_generated_parent (id) VALUES (1);
SELECT * FROM t_generated_parent ORDER BY id;
DROP TABLE t_generated_parent;

-- Reading parts that lack both columns.
CREATE TABLE t_generated_parent (id UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_generated_parent VALUES (1);
ALTER TABLE t_generated_parent ADD COLUMN source Tuple(a UInt8), ADD COLUMN c Tuple(b UInt8 DEFAULT source.a);
INSERT INTO t_generated_parent (id) VALUES (2);
INSERT INTO t_generated_parent (id, source) VALUES (3, tuple(9));
SELECT * FROM t_generated_parent ORDER BY id;
SELECT c FROM t_generated_parent ORDER BY id;
SELECT c.b FROM t_generated_parent ORDER BY id;
DROP TABLE t_generated_parent;

-- A later `MODIFY COLUMN` of the same query changes the type, so that the column also owns the subcolumn
-- referenced by the default it keeps. A default cannot depend on its own column, so the reference stays
-- bound to the other owner `c.n`, as it would be without the type change.
DROP TABLE IF EXISTS t_later_type_change;
CREATE TABLE t_later_type_change
(
    id UInt8,
    `c.n` Tuple(x UInt8),
    c Tuple(b UInt8, m Tuple(x UInt8))
) ENGINE = Memory;
ALTER TABLE t_later_type_change
    MODIFY COLUMN c Tuple(b UInt8 DEFAULT `c.n.x`, m Tuple(x UInt8)),
    MODIFY COLUMN c Tuple(b UInt8, n Tuple(x UInt8));
SELECT name, type, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_later_type_change' ORDER BY position;
INSERT INTO t_later_type_change (id, `c.n`) VALUES (1, tuple(7));
SELECT * FROM t_later_type_change;
DROP TABLE t_later_type_change;

-- The same in separate queries.
CREATE TABLE t_later_type_change
(
    id UInt8,
    `c.n` Tuple(x UInt8),
    c Tuple(b UInt8, m Tuple(x UInt8))
) ENGINE = Memory;
ALTER TABLE t_later_type_change MODIFY COLUMN c Tuple(b UInt8 DEFAULT `c.n.x`, m Tuple(x UInt8));
INSERT INTO t_later_type_change (id, `c.n`) VALUES (1, tuple(7));
ALTER TABLE t_later_type_change MODIFY COLUMN c Tuple(b UInt8, n Tuple(x UInt8));
INSERT INTO t_later_type_change (id, `c.n`) VALUES (2, tuple(8));
SELECT * FROM t_later_type_change ORDER BY id;
DROP TABLE t_later_type_change;
