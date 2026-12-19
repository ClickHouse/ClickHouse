-- With `prefer_column_name_to_alias`, the identifier `getSubcolumn` refers to the column of the table with this name,
-- not to the callable alias `getSubcolumn`, which is renamed when a reference to a subcolumn is rewritten.

SET prefer_column_name_to_alias = 1;

DROP TABLE IF EXISTS t_get_subcolumn_alias;
CREATE TABLE t_get_subcolumn_alias
(
    source Tuple(a UInt8),
    getSubcolumn UInt8,
    d UInt8 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1])) + getSubcolumn + `source.a`
) ENGINE = Memory;
INSERT INTO t_get_subcolumn_alias (source, getSubcolumn) VALUES (tuple(3), 5);
INSERT INTO t_get_subcolumn_alias (getSubcolumn) VALUES (7);
SELECT d FROM t_get_subcolumn_alias ORDER BY d;
DROP TABLE t_get_subcolumn_alias;

-- Without a column `getSubcolumn`, the calls of the alias still work.
CREATE TABLE t_get_subcolumn_alias
(
    source Tuple(a UInt8),
    d UInt8 DEFAULT arraySum(arrayMap((x -> x + 1) AS getSubcolumn, [1])) + getSubcolumn(10) + `source.a`
) ENGINE = Memory;
INSERT INTO t_get_subcolumn_alias (source) VALUES (tuple(3));
INSERT INTO t_get_subcolumn_alias (d) VALUES (100);
SELECT d FROM t_get_subcolumn_alias ORDER BY d;
DROP TABLE t_get_subcolumn_alias;
