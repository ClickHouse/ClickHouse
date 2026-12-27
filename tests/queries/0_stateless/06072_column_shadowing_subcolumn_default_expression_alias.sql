-- An alias in a `DEFAULT` expression with the name of a subcolumn of a calculated column (`9 AS p.size0`) is found
-- before that subcolumn, so omitting the column `p` must store the same value as supplying its default.

DROP TABLE IF EXISTS t_default_alias;
DROP TABLE IF EXISTS t_default_alias_lambda;

CREATE TABLE t_default_alias
(
    id UInt8,
    p Array(UInt64) DEFAULT [7],
    d UInt64 DEFAULT plus(`p.size0`, 9 AS `p.size0`)
) ENGINE = Memory;

INSERT INTO t_default_alias (id, p) VALUES (1, [7]);
INSERT INTO t_default_alias (id) VALUES (2);

SELECT * FROM t_default_alias ORDER BY id;

DROP TABLE t_default_alias;

-- The alias is visible in the body of a lambda as well.
CREATE TABLE t_default_alias_lambda
(
    id UInt8,
    p Array(UInt64) DEFAULT [7],
    e UInt64 DEFAULT arraySum(arrayMap(x -> x + `p.size0`, [1, 2])) + (10 AS `p.size0`)
) ENGINE = Memory;

INSERT INTO t_default_alias_lambda (id, p) VALUES (1, [7]);
INSERT INTO t_default_alias_lambda (id) VALUES (2);

SELECT * FROM t_default_alias_lambda ORDER BY id;

DROP TABLE t_default_alias_lambda;
