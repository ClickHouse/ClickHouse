-- Only the defaults that are calculated for the block share the scope of aliases: a callable alias `getSubcolumn` in
-- the default of a column that is not required (an unused `ALIAS` or `EPHEMERAL` column, or a column that is not
-- read) does not prevent reading a subcolumn of a calculated column.

DROP TABLE IF EXISTS t;
CREATE TABLE t
(
    id UInt8,
    a UInt8 ALIAS arraySum(arrayMap((x -> x) AS getSubcolumn, [1])),
    b UInt8 ALIAS getSubcolumn(1),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y`
) ENGINE = Memory;

INSERT INTO t (id) VALUES (1);
INSERT INTO t (id, `source.x`) VALUES (2, tuple(8));
SELECT id, `source.x`, d FROM t ORDER BY id;
DROP TABLE t;

CREATE TABLE t
(
    id UInt8,
    e UInt8 EPHEMERAL arraySum(arrayMap((x -> x) AS getSubcolumn, [1])),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y`
) ENGINE = Memory;

INSERT INTO t (id) VALUES (1);
SELECT id, `source.x`, d FROM t ORDER BY id;
DROP TABLE t;

-- A default that is required through another one is in the scope: its alias `getSubcolumn` is a lambda, which
-- would capture the calls of `getSubcolumn`, so the subcolumn is read by its name.
CREATE TABLE t
(
    id UInt8,
    a UInt8 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1])),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y` + a
) ENGINE = Memory;

INSERT INTO t (id, `source.x`) VALUES (1, tuple(8));
SELECT id, `source.x`, a, d FROM t ORDER BY id;
DROP TABLE t;
