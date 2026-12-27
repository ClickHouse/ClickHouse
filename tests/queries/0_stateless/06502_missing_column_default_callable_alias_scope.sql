-- The default expressions of the missing columns share the scope of the aliases. A callable alias of one of them that
-- has the name of a function added for another missing column is renamed, and the new name must not capture a call
-- of a SQL function in another default expression, nor reject a default expression when no function is added.

DROP FUNCTION IF EXISTS __alias_defaultValueOfTypeName;
DROP TABLE IF EXISTS t_alias_scope;
DROP TABLE IF EXISTS t_alias_scope_memory;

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

DROP TABLE t_alias_scope;
DROP TABLE t_alias_scope_memory;
DROP FUNCTION __alias_defaultValueOfTypeName;
