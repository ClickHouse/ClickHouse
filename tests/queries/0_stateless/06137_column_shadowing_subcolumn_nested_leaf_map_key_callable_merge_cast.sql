-- A leaf `n.x.y` of a `Nested` column that a part does not hold is read from its default, not from the path `y` of
-- the leaf `n.x` of type `Array(JSON)` that the part collects into `n`.
DROP TABLE IF EXISTS t_nested_leaf;
CREATE TABLE t_nested_leaf (`n.x` Array(JSON), `n.x.y` Array(UInt64) DEFAULT [7])
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0;
INSERT INTO t_nested_leaf (`n.x`) VALUES (['{"y":11}']);
SELECT `n.x.y` FROM t_nested_leaf;
ALTER TABLE t_nested_leaf CLEAR COLUMN `n.x.y` SETTINGS mutations_sync = 2;
SELECT `n.x.y` FROM t_nested_leaf;
SELECT n.x, `n.x.y` FROM t_nested_leaf;
OPTIMIZE TABLE t_nested_leaf FINAL;
SELECT `n.x.y` FROM t_nested_leaf;
DROP TABLE t_nested_leaf;

-- An alias of a value (`0 AS f`) does not hide a callable alias `f` of an outer lambda from the function lookup,
-- so `abs(-2)` calls the lambda `f` through the alias `f AS abs`, also when the column `abs` is filled from its default.
DROP TABLE IF EXISTS t_value_alias;
CREATE TABLE t_value_alias
(
    id UInt8,
    abs Array(UInt64) DEFAULT [7],
    d Int64 DEFAULT arraySum(arrayMap((y -> y + 1) AS f, [0]))
        + arraySum(arrayMap(z -> (0 AS f) + (f AS abs) + abs(-2) + `abs.size0`, [0]))
) ENGINE = Memory;
INSERT INTO t_value_alias (id, abs) VALUES (1, [7]);
INSERT INTO t_value_alias (id) VALUES (2);
SELECT id, abs, d FROM t_value_alias ORDER BY id;
DROP TABLE t_value_alias;

-- No name under the key `key_5` of a `Map(UInt64, ...)` is a key, so dropping a column `a.key_5` is allowed.
DROP TABLE IF EXISTS t_map_key;
CREATE TABLE t_map_key (id UInt64, a Map(UInt64, UInt64), `a.key_5` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_map_key VALUES (1, map(5, 22), 7);
ALTER TABLE t_map_key DROP COLUMN `a.key_5`;
SELECT id, a, `a.key_5` FROM t_map_key;
DROP TABLE t_map_key;

-- A field of the `Merge` type of a column that the `ALIAS` column of the child lacks is taken from the `ALIAS` column
-- converted to the `Merge` type.
DROP TABLE IF EXISTS m_alias_cast;
DROP TABLE IF EXISTS b_alias_cast;
CREATE TABLE b_alias_cast (a JSON, `a.x` Tuple(z UInt64) ALIAS tuple(8)) ENGINE = Memory;
INSERT INTO b_alias_cast (a) VALUES ('{"x":{"y":5}}');
CREATE TABLE m_alias_cast (a JSON, `a.x` Tuple(z UInt64, y UInt64)) ENGINE = Merge(currentDatabase(), '^b_alias_cast$');
SELECT `a.x.y` FROM m_alias_cast;
SELECT `a.x.y`, `a.x.z`, `a.x` FROM m_alias_cast;
SELECT `a.x.z` FROM m_alias_cast;
DROP TABLE m_alias_cast;
DROP TABLE b_alias_cast;
