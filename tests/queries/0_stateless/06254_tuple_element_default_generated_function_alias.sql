-- The pull-up of `DEFAULT` expressions written inside `Tuple` data types wraps them into calls of `tuple`,
-- `defaultValueOfTypeName` and `CAST`. A lambda alias with such a name in the scope of the defaults would capture
-- these calls and silently change the default, so it is rejected. An alias in the body of a lambda is local to it.

DROP TABLE IF EXISTS t_generated_alias;

CREATE TABLE t_generated_alias (id UInt8, c Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS defaultValueOfTypeName, [0])), b UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_generated_alias (id UInt8, c Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS tuple, [0])), b UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_generated_alias (id UInt8, c Tuple(t Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS tuple, [0])), b UInt8), d UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_generated_alias (id UInt8, c Variant(String, Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS CAST, [0])), b UInt8))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_generated_alias (id UInt8, c Tuple(a UInt8 DEFAULT arraySum(arrayMap(x -> arraySum(arrayMap((y -> 7) AS defaultValueOfTypeName, [x])), [0])), b UInt8)) ENGINE = Memory;
INSERT INTO t_generated_alias (id) VALUES (1);
SELECT c FROM t_generated_alias;

ALTER TABLE t_generated_alias ADD COLUMN e Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS defaultValueOfTypeName, [0])), b UInt8); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_generated_alias MODIFY COLUMN c Tuple(a UInt8 DEFAULT arraySum(arrayMap((x -> 7) AS defaultValueOfTypeName, [0])), b UInt8); -- { serverError BAD_ARGUMENTS }

DROP TABLE t_generated_alias;

-- With `prefer_column_name_to_alias`, a value alias of the column `getSubcolumn` (`getSubcolumn AS g`) that is never
-- called refers only to the column, so the default that reads a subcolumn can be rewritten.
SET prefer_column_name_to_alias = 1;
DROP TABLE IF EXISTS t_value_alias;
CREATE TABLE t_value_alias
(
    source Tuple(a UInt8),
    getSubcolumn UInt8,
    d UInt8 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1])) + (getSubcolumn AS g) + `source.a`
) ENGINE = Memory;
INSERT INTO t_value_alias (source, getSubcolumn) VALUES (tuple(3), 5);
SELECT d FROM t_value_alias;
DROP TABLE t_value_alias;
