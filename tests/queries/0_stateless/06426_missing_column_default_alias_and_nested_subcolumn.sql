-- The default of a column missing in a part is calculated together with the defaults that depend on it,
-- in one list of expressions with one scope of aliases.

-- A callable alias in one default expression does not replace the functions that build the default of another column.
DROP TABLE IF EXISTS t_default_callable_alias;
CREATE TABLE t_default_callable_alias (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_default_callable_alias VALUES (1);
ALTER TABLE t_default_callable_alias
    ADD COLUMN n UInt32,
    ADD COLUMN p Nullable(String),
    ADD COLUMN d UInt32 DEFAULT n + arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1])),
    ADD COLUMN e UInt32 DEFAULT arraySum(arrayMap((x -> 5) AS getSubcolumn, [1]));
SELECT n, d FROM t_default_callable_alias;
SELECT d FROM t_default_callable_alias;
SELECT `p.null`, e FROM t_default_callable_alias;
DROP TABLE t_default_callable_alias;

-- A default that reads a subcolumn of a `Nested` member missing in a part takes it from the member built from
-- the sizes of its stored siblings, like a read of the member itself.
DROP TABLE IF EXISTS t_default_nested_subcolumn;
CREATE TABLE t_default_nested_subcolumn (id UInt32, n Nested(a UInt32)) ENGINE = MergeTree ORDER BY id
    SETTINGS share_nested_offsets = 1;
INSERT INTO t_default_nested_subcolumn VALUES (1, [10, 20]);
ALTER TABLE t_default_nested_subcolumn
    ADD COLUMN `n.b` Array(Nullable(String)),
    ADD COLUMN d Array(UInt8) DEFAULT `n.b`.null,
    ADD COLUMN s UInt64 DEFAULT `n.b`.size0;
SELECT `n.b` FROM t_default_nested_subcolumn;
SELECT d FROM t_default_nested_subcolumn;
SELECT s FROM t_default_nested_subcolumn;
SELECT d, `n.b.null` FROM t_default_nested_subcolumn;
DROP TABLE t_default_nested_subcolumn;
