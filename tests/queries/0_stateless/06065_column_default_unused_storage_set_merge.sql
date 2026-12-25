-- A default whose `x IN <Set table>` is in a branch removed by constant folding does not read the table,
-- so a background merge, which cannot read other tables, still materializes it.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS ready;

CREATE TABLE ready (p UInt64) ENGINE = Set;
INSERT INTO ready VALUES (1);

CREATE TABLE t (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t VALUES (1);
ALTER TABLE t ADD COLUMN f UInt8 DEFAULT if(0, p IN ready, 1);
SELECT p, f FROM t;
OPTIMIZE TABLE t FINAL;
SELECT p, f FROM t;

-- A used set from a `Set` table still cannot be read by a merge.
ALTER TABLE t ADD COLUMN g UInt8 DEFAULT p IN ready;
SELECT p, f, g FROM t;
OPTIMIZE TABLE t FINAL; -- { serverError ACCESS_DENIED }

DROP TABLE t;
DROP TABLE ready;
