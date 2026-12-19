-- A `DEFAULT` expression may reference a subcolumn of an `ALIAS` column: the analyzer resolves it, and the
-- `ALIAS` column is computed by its expression when the default is evaluated.

DROP TABLE IF EXISTS t_alias_owned_subcolumn;

-- A default inside a tuple element.
CREATE TABLE t_alias_owned_subcolumn
(
    id UInt8,
    source Tuple(a UInt8) ALIAS tuple(id + 6),
    c Tuple(b UInt8 DEFAULT source.a)
) ENGINE = Memory;
INSERT INTO t_alias_owned_subcolumn (id) VALUES (1);
INSERT INTO t_alias_owned_subcolumn (id, c) VALUES (2, tuple(42));
SELECT id, c FROM t_alias_owned_subcolumn ORDER BY id;
DROP TABLE t_alias_owned_subcolumn;

-- An ordinary column default.
CREATE TABLE t_alias_owned_subcolumn
(
    id UInt8,
    source Tuple(a UInt8) ALIAS tuple(id + 6),
    d UInt8 DEFAULT source.a
) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_owned_subcolumn (id) VALUES (1);
SELECT id, d FROM t_alias_owned_subcolumn ORDER BY id;
DROP TABLE t_alias_owned_subcolumn;
