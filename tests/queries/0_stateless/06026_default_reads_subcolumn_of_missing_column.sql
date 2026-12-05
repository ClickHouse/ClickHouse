-- A column the part does not store has a `DEFAULT` that reads a subcolumn of another column the part does not store.
-- The parent is evaluated from its own `DEFAULT` whether or not the query reads it.

DROP TABLE IF EXISTS t_default_reads_subcolumn;
CREATE TABLE t_default_reads_subcolumn (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_default_reads_subcolumn VALUES (0), (1);
ALTER TABLE t_default_reads_subcolumn ADD COLUMN b Tuple(x UInt64, y UInt64) DEFAULT tuple(id + 100, id + 200);
ALTER TABLE t_default_reads_subcolumn ADD COLUMN y UInt64 DEFAULT b.x;
ALTER TABLE t_default_reads_subcolumn ADD COLUMN z UInt64 DEFAULT b.y + y;

SELECT id, y FROM t_default_reads_subcolumn ORDER BY id;
SELECT id, z FROM t_default_reads_subcolumn ORDER BY id;
SELECT id, b, y, z FROM t_default_reads_subcolumn ORDER BY id;
SELECT id FROM t_default_reads_subcolumn WHERE y = 101;

DROP TABLE t_default_reads_subcolumn;
