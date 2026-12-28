-- `a.size1` of an `Array(Array(UInt64))` is an `Array(UInt64)`, but `a.size1.size0` is no subcolumn of `a`,
-- so no names are resolved under a column `a.size1`, and it may be dropped.

DROP TABLE IF EXISTS t_drop_size1;

CREATE TABLE t_drop_size1 (a Array(Array(UInt64)), `a.size1` Array(UInt64))
ENGINE = MergeTree ORDER BY tuple() SETTINGS share_nested_offsets = 0;

INSERT INTO t_drop_size1 VALUES ([[1, 2], [3]], [9]);
ALTER TABLE t_drop_size1 DROP COLUMN `a.size1`;
SELECT a, a.size1 FROM t_drop_size1;

DROP TABLE t_drop_size1;
