-- An alias in the body of a lambda is visible only in that lambda: it does not bind the same name outside of it.
-- So the outer `c.a` below is a reference to the column `c` itself, which a default cannot depend on.
DROP TABLE IF EXISTS t_lambda_local_alias;

CREATE TABLE t_lambda_local_alias
(
    id UInt8,
    c Tuple(a UInt8 DEFAULT arraySum(arrayMap(x -> (1 AS `c.a`), [0])) + `c.a`)
) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

-- Inside the lambda, the alias still binds the name.
CREATE TABLE t_lambda_local_alias
(
    id UInt8,
    c Tuple(a UInt8 DEFAULT arraySum(arrayMap(x -> (1 AS `c.a`) + `c.a`, [0])))
) ENGINE = Memory;

INSERT INTO t_lambda_local_alias (id) VALUES (1);
SELECT id, c FROM t_lambda_local_alias;

DROP TABLE t_lambda_local_alias;

-- With `prefer_column_name_to_alias`, the bare `source` refers to the column `source`, not to the alias of the
-- expression with the same name, also when a reference to the subcolumn `source.a` is rewritten.
SET prefer_column_name_to_alias = 1;

DROP TABLE IF EXISTS t_prefer_column_name;

CREATE TABLE t_prefer_column_name
(
    id UInt8,
    source Tuple(a UInt8),
    d UInt8 DEFAULT tupleElement((CAST(tuple(7), 'Tuple(a UInt8)') AS source), 1) + tupleElement(source, 1) + `source.a`
) ENGINE = Memory;

INSERT INTO t_prefer_column_name (id, source) VALUES (1, tuple(3));
INSERT INTO t_prefer_column_name (id) VALUES (2);
SELECT id, source, d FROM t_prefer_column_name ORDER BY id;

DROP TABLE t_prefer_column_name;
