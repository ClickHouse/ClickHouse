-- A default that binds a subcolumn-looking name to its own alias or lambda parameter does not reference
-- a subcolumn of the column it defines, so `ALTER` must not reject it.

DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias
(
    id UInt8,
    c Tuple(a UInt8, b UInt8) DEFAULT tuple(0, (1 AS `c.a`) + `c.a`)
) ENGINE = Memory;
INSERT INTO t_alias (id) VALUES (1);
SELECT c FROM t_alias;
ALTER TABLE t_alias MODIFY COLUMN c Tuple(a UInt8, b UInt8) COMMENT 'comment';
INSERT INTO t_alias (id) VALUES (2);
SELECT id, c FROM t_alias ORDER BY id;
DROP TABLE t_alias;

DROP TABLE IF EXISTS t_lambda;
CREATE TABLE t_lambda
(
    id UInt8,
    c Tuple(n Tuple(v UInt8), b UInt8) DEFAULT tuple(tuple(1), arraySum(arrayMap(`c.n` -> `c.n`.v, [tuple(2)::Tuple(v UInt8)])))
) ENGINE = Memory;
INSERT INTO t_lambda (id) VALUES (1);
ALTER TABLE t_lambda MODIFY COLUMN c Tuple(n Tuple(v UInt8), b UInt8) COMMENT 'comment';
INSERT INTO t_lambda (id) VALUES (2);
SELECT id, c FROM t_lambda ORDER BY id;
DROP TABLE t_lambda;

-- A real reference to its own subcolumn is still rejected.
DROP TABLE IF EXISTS t_self;
CREATE TABLE t_self (id UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;
ALTER TABLE t_self MODIFY COLUMN c Tuple(a UInt8, b UInt8) DEFAULT tuple(0, `c.a`); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_self;
