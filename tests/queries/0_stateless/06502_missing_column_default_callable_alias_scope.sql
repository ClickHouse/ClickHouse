-- The default expressions of the missing columns share the scope of the aliases. When a callable alias of one of them
-- has the name of a function that would be added for another missing column, the function is not added, and the default
-- expressions are left as they are: they must not capture a call of a SQL function in another default expression, collide
-- with another defaulted column, or be rejected.

DROP FUNCTION IF EXISTS __alias_defaultValueOfTypeName;
DROP TABLE IF EXISTS t_alias_scope;
DROP TABLE IF EXISTS t_alias_scope_memory;
DROP TABLE IF EXISTS t_alias_scope_column;
DROP TABLE IF EXISTS t_alias_scope_nested;
DROP TABLE IF EXISTS t_alias_scope_prefer;

CREATE FUNCTION __alias_defaultValueOfTypeName AS x -> 5;

CREATE TABLE t_alias_scope (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_scope VALUES (1);
ALTER TABLE t_alias_scope
    ADD COLUMN d UInt32 DEFAULT arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1])),
    ADD COLUMN e UInt32 DEFAULT __alias_defaultValueOfTypeName(1),
    ADD COLUMN f Nullable(UInt32);

SELECT d, e FROM t_alias_scope;
SELECT d, f FROM t_alias_scope;
SELECT d, e, f FROM t_alias_scope;

CREATE TABLE t_alias_scope_memory
(
    id UInt32,
    d UInt32 DEFAULT arraySum(arrayMap((x -> 42) AS getSubcolumn, [1]))
        + arraySum(arrayMap(getSubcolumn -> (getSubcolumn AS g), [1]))
) ENGINE = Memory;
INSERT INTO t_alias_scope_memory (id) VALUES (1);
SELECT d FROM t_alias_scope_memory;

-- The added default of `n` must not collide with another defaulted column.
CREATE TABLE t_alias_scope_column (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_scope_column VALUES (1);
ALTER TABLE t_alias_scope_column
    ADD COLUMN n UInt32,
    ADD COLUMN d UInt32 DEFAULT n + arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1])),
    ADD COLUMN __alias_defaultValueOfTypeName UInt32 DEFAULT 5;
SELECT d, __alias_defaultValueOfTypeName FROM t_alias_scope_column;

-- A nested lambda that binds the name as a value is accepted when the default of `n` is added.
CREATE TABLE t_alias_scope_nested (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_scope_nested VALUES (1);
ALTER TABLE t_alias_scope_nested
    ADD COLUMN n UInt32,
    ADD COLUMN d UInt32 DEFAULT n
        + arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1]))
        + arraySum(arrayMap(defaultValueOfTypeName -> (defaultValueOfTypeName AS g), [1]));
SELECT d FROM t_alias_scope_nested;

-- A physical column with the name of the callable alias is preferred to it.
CREATE TABLE t_alias_scope_prefer (id UInt32, defaultValueOfTypeName UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_scope_prefer VALUES (1, 7);
ALTER TABLE t_alias_scope_prefer
    ADD COLUMN n UInt32,
    ADD COLUMN d UInt32 DEFAULT defaultValueOfTypeName + n + arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1]));
SELECT d FROM t_alias_scope_prefer SETTINGS prefer_column_name_to_alias = 1;

DROP TABLE t_alias_scope;
DROP TABLE t_alias_scope_memory;
DROP TABLE t_alias_scope_column;
DROP TABLE t_alias_scope_nested;
DROP TABLE t_alias_scope_prefer;
DROP FUNCTION __alias_defaultValueOfTypeName;
