-- A DEFAULT expression inside a tuple element may define a local alias that has the name of a tuple
-- element (or of a subcolumn of the column itself) and reference it: the reference is bound to the alias.

DROP TABLE IF EXISTS t_alias_create;
CREATE TABLE t_alias_create
(
    id UInt8,
    c Tuple(a UInt8 DEFAULT (1 AS b) + b, b UInt8)
) ENGINE = Memory;
INSERT INTO t_alias_create (id) VALUES (1);
SELECT c FROM t_alias_create;
DROP TABLE t_alias_create;

DROP TABLE IF EXISTS t_alias_subcolumn;
CREATE TABLE t_alias_subcolumn
(
    id UInt8,
    c Tuple(a UInt8 DEFAULT (3 AS `c.b`) + `c.b`, b UInt8)
) ENGINE = Memory;
INSERT INTO t_alias_subcolumn (id) VALUES (1);
SELECT c FROM t_alias_subcolumn;
DROP TABLE t_alias_subcolumn;

DROP TABLE IF EXISTS t_alias_alter;
CREATE TABLE t_alias_alter (id UInt8) ENGINE = Memory;
ALTER TABLE t_alias_alter ADD COLUMN c Tuple(a UInt8 DEFAULT (1 AS b) + b, b UInt8);
INSERT INTO t_alias_alter (id) VALUES (1);
ALTER TABLE t_alias_alter MODIFY COLUMN c Tuple(a UInt8 DEFAULT (2 AS b) + b, b UInt8);
INSERT INTO t_alias_alter (id) VALUES (2);
SELECT id, c FROM t_alias_alter ORDER BY id;
DROP TABLE t_alias_alter;

-- A reference to an element without a local alias is still rejected.
CREATE TABLE t_alias_bad (id UInt8, c Tuple(a UInt8 DEFAULT (1 AS x) + b, b UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
-- An identifier with its own name as an alias is still a reference.
CREATE TABLE t_alias_bad (id UInt8, c Tuple(a UInt8 DEFAULT (b AS b), b UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
