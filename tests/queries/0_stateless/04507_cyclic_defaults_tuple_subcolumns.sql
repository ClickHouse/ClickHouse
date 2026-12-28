-- https://github.com/ClickHouse/ClickHouse/issues/107987
DROP TABLE IF EXISTS table_with_cyclic_defaults_tuple_subcolumns;

CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    a Tuple(x Int32, y Int32) DEFAULT (b.x, b.x),
    b Tuple(x Int32, y Int32) DEFAULT (c.x, 2),
    c Tuple(x Int32, y Int32) DEFAULT (a.x, 2)
) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}

-- The same cycle with each subcolumn written as one quoted identifier.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    a Tuple(x Int32, y Int32) DEFAULT (`b.x`, `b.x`),
    b Tuple(x Int32, y Int32) DEFAULT (`c.x`, 2),
    c Tuple(x Int32, y Int32) DEFAULT (`a.x`, 2)
) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}

-- Without a cycle, both spellings resolve to the subcolumn.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    a Tuple(x Int32, y Int32),
    b Int32 DEFAULT a.x,
    c Int32 DEFAULT `a.y`
) ENGINE = Memory;

INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (a) VALUES ((1, 2));
SELECT * FROM table_with_cyclic_defaults_tuple_subcolumns;

DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A column literally named `a.x`, with no default, is not a subcolumn of `a`: no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    `a.x` Int32,
    a Tuple(x Int32) ALIAS tuple(`a.x`)
) ENGINE = Memory;

INSERT INTO table_with_cyclic_defaults_tuple_subcolumns VALUES (3);
SELECT a FROM table_with_cyclic_defaults_tuple_subcolumns;

DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A `Tuple` column `a.x` next to a column `a`: `` `a.x`.y `` reads `a.x`, whose type has the subcolumn `y`, not `a`,
-- so the defaults form the chain `a -> b -> a.x`, with no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    `a.x` Tuple(y UInt32),
    a UInt32 DEFAULT b,
    b UInt32 DEFAULT `a.x`.y
) ENGINE = Memory;

INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (`a.x`) VALUES ((7));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns;

DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- Next to a `Tuple` column `a.x` declared first, `a.x.y` is registered as the subcolumn `y` of `a.x`, not as the subcolumn `x.y`
-- of `a`, and the analyzer reads it from `a.x`: the defaults form the chain `a -> b -> a.x`, with no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    `a.x` Tuple(y UInt32),
    a Tuple(x Tuple(y UInt32)) DEFAULT tuple(tuple(b)),
    b UInt32 DEFAULT `a.x`.y
) ENGINE = Memory;

INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (`a.x`) VALUES ((7));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns;

DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- An ALTER that closes a cycle through the existing defaults is rejected; one that only reads them is not.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    a Tuple(x Int32, y Int32),
    b Tuple(x Int32, y Int32) DEFAULT (c.x, 2),
    c Tuple(x Int32, y Int32) DEFAULT (a.x, 2)
) ENGINE = Memory;

ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a Tuple(x Int32, y Int32) DEFAULT (b.x, 2); -- {serverError CYCLIC_ALIASES}
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN d Int32 DEFAULT b.x;

DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- The cycle check sees the defaults as they are after the `RENAME COLUMN` commands of the same `ALTER`.
-- `c DEFAULT b` reads `d` after the rename, so the new `b DEFAULT c` makes the chain `b -> c -> d -> a`, with no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a UInt32, b UInt32 DEFAULT a, c UInt32 DEFAULT b) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns RENAME COLUMN b TO d, ADD COLUMN b UInt32 DEFAULT c;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (a) VALUES (7);
SELECT a, d, c, b FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- `c DEFAULT x` reads `y` after the rename, so the new `a DEFAULT c` closes the cycle `a -> c -> y -> a`.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (x UInt32 DEFAULT a, a UInt32, c UInt32 DEFAULT x) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns RENAME COLUMN x TO y, MODIFY COLUMN a DEFAULT c; -- {serverError CYCLIC_ALIASES}
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A column added and then renamed by the same `ALTER` keeps its new default under the new name: `f DEFAULT c`.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (c UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN e UInt32 DEFAULT c, RENAME COLUMN e TO f, MODIFY COLUMN c DEFAULT f; -- {serverError CYCLIC_ALIASES}
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A column dropped and added again by the same `ALTER` has the default of its last `ADD COLUMN`: `c` has none, so the
-- defaults are `a -> c` and `b -> a`, with no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a UInt32, b UInt32 DEFAULT a) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN c UInt32 DEFAULT b, DROP COLUMN c, ADD COLUMN c UInt32, MODIFY COLUMN a DEFAULT c;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (c) VALUES (7);
SELECT a, b, c FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- Here the last `ADD COLUMN` gives `c DEFAULT b`, which closes the cycle `a -> c -> b -> a`.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a UInt32, b UInt32 DEFAULT a) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN c UInt32, DROP COLUMN c, ADD COLUMN c UInt32 DEFAULT b, MODIFY COLUMN a DEFAULT c; -- {serverError CYCLIC_ALIASES}
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- Only the defaults after the `ALTER` count: a default that a later command of the same `ALTER` removes does not close a
-- cycle, whether by `REMOVE DEFAULT` or by dropping the column and adding it again without one. Only `b DEFAULT a.x` remains.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a Tuple(x UInt32) DEFAULT tuple(0), b UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a DEFAULT tuple(b), MODIFY COLUMN b DEFAULT a.x, MODIFY COLUMN a REMOVE DEFAULT;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (a) VALUES ((7));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a Tuple(x UInt32), b UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a DEFAULT tuple(b), MODIFY COLUMN b DEFAULT a.x, DROP COLUMN a, ADD COLUMN a Tuple(x UInt32);
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (a) VALUES ((8));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- The defaults of the columns with a TTL are also analysed under temporary names (`<column>_tmp_ttl_default`), which a column
-- may have: that is not a cycle, at `CREATE`, on `ALTER` and when the table is attached.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (c UInt32 DEFAULT c_tmp_ttl_default + 1, c_tmp_ttl_default UInt32, d Date) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN c TTL d + INTERVAL 1 DAY;
DETACH TABLE table_with_cyclic_defaults_tuple_subcolumns;
ATTACH TABLE table_with_cyclic_defaults_tuple_subcolumns;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (c_tmp_ttl_default, d) VALUES (6, '2100-01-01');
SELECT c FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (c UInt32 DEFAULT c_tmp_ttl_default + 1 TTL d + INTERVAL 1 DAY, c_tmp_ttl_default UInt32, d Date) ENGINE = MergeTree ORDER BY tuple();
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;


-- With `flatten_nested`, `ADD COLUMN` of a `Nested` column adds its fields, each with the default: `n.x` reads itself.
SET flatten_nested = 1;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Array(UInt32)) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN n Nested(x UInt32) DEFAULT arrayResize([], length(n.x)); -- {serverError CYCLIC_ALIASES}
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN n Nested(x UInt32, y UInt32) MATERIALIZED arrayResize([], length(n.y)) AFTER id; -- {serverError CYCLIC_ALIASES}
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN n Nested(x UInt32) ALIAS arrayResize([], length(n.x)); -- {serverError CYCLIC_ALIASES}
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a DEFAULT n.x, ADD COLUMN n Nested(x UInt32) DEFAULT arrayResize([], length(a)); -- {serverError CYCLIC_ALIASES}
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN n Nested(x UInt32, y UInt32) DEFAULT arrayResize([], length(a));
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns RENAME COLUMN n.y TO n.z, MODIFY COLUMN a DEFAULT n.z; -- {serverError CYCLIC_ALIASES}
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id, a) VALUES (1, [7, 8]);
SELECT id, a, length(n.x), length(n.y) FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- Without `flatten_nested`, the `Nested` column `n` reads its own subcolumn `n.x`.
SET flatten_nested = 0;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN n Nested(x UInt32) DEFAULT [tuple(length(n.x))]; -- {serverError CYCLIC_ALIASES}
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- An alias defined in the default shadows the column: `` `a.x` `` is the constant `1`, not the subcolumn of `a`, so no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Tuple(x UInt32) DEFAULT tuple((1 AS `a.x`) + `a.x`)) ENGINE = Memory;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id) VALUES (1);
SELECT a FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Tuple(x UInt32)) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a Tuple(x UInt32) DEFAULT tuple((1 AS `a.x`) + `a.x`);
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns ADD COLUMN c Tuple(x UInt32) DEFAULT tuple((2 AS `c.x`) + `c.x`);
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id) VALUES (1);
SELECT a, c FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A lambda parameter shadows the column of the same name: no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    id UInt32,
    b UInt64 DEFAULT length(a),
    a Array(UInt32) DEFAULT arrayMap(b -> b + 1, [1]),
    x Tuple(y UInt32) DEFAULT tuple(arraySum(arrayMap(x -> x, [1, 2])))
) ENGINE = Memory;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id) VALUES (1);
SELECT a, b, x FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A column read through an alias or in a lambda body still closes a cycle, as does one whose read is folded to a constant.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a Tuple(x UInt32) DEFAULT tuple((b.x AS q) + q), b Tuple(x UInt32) DEFAULT tuple(a.x)) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a Array(UInt32) DEFAULT arrayMap(v -> v + b.x, [1]), b Tuple(x UInt32) DEFAULT tuple(length(a))) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a String DEFAULT toTypeName(b), b String DEFAULT a) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}

-- An ALIAS column does not register subcolumns, so next to it `` `a.x`.y `` reads the `Tuple` column `a.x`, even though `a`
-- is declared first: the defaults form the chain `a -> b -> a.x`, with no cycle.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    id UInt32,
    a Tuple(x Tuple(y UInt32)) ALIAS tuple(tuple(b)),
    `a.x` Tuple(y UInt32),
    b UInt32 DEFAULT `a.x`.y
) ENGINE = Memory;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id, `a.x`) VALUES (1, (7));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN b UInt32 DEFAULT `a.x`.y + 1;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id, `a.x`) VALUES (2, (7));
SELECT a, b FROM table_with_cyclic_defaults_tuple_subcolumns WHERE id = 2;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- A `Nested` prefix is read from the members in the block, without those still to be calculated: the default of `n.b`
-- that names `n` does not read itself.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (`n.a` Array(UInt64), `n.b` Array(UInt64) DEFAULT arrayMap(e -> e.a + 1, n)) ENGINE = Memory;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (`n.a`) VALUES ([3, 4]);
SELECT n.b FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- The subcolumns of an ALIAS column are not registered, but a default that reads one reads the ALIAS column: `b` reads `a`,
-- whose expression reads `b`. The same for a dynamic subcolumn of a `JSON` column.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Tuple(x UInt32) ALIAS tuple(b), b UInt32 DEFAULT a.x) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Tuple(x UInt32) ALIAS tuple(b), b UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN b UInt32 DEFAULT a.x; -- {serverError CYCLIC_ALIASES}
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, j JSON DEFAULT CAST(concat('{"x":', toString(b), '}'), 'JSON'), b UInt32 DEFAULT j.x::UInt32) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}

-- A column whose type comes from its default is bound with that type, so `e DEFAULT d.1` does not hide the cycle `a -> b -> a`,
-- nor make a lambda parameter read the column of the same name.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (id UInt32, a Tuple(x UInt32) DEFAULT tuple(b), b UInt32 DEFAULT a.x, d DEFAULT tuple(1), e DEFAULT d.1) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns
(
    id UInt32,
    b UInt64 DEFAULT length(a),
    a Array(UInt32) DEFAULT arrayMap(b -> b + 1, [1]),
    d DEFAULT tuple(1),
    e DEFAULT d.1
) ENGINE = Memory;
INSERT INTO table_with_cyclic_defaults_tuple_subcolumns (id) VALUES (1);
SELECT a, b, d, e FROM table_with_cyclic_defaults_tuple_subcolumns;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;

-- When the defaults do not analyse, a subcolumn still reads its column: here `b.1` reads `b` before its type is known.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a Tuple(x UInt32) DEFAULT tuple(b.1), b DEFAULT tuple(a.x)) ENGINE = Memory; -- {serverError CYCLIC_ALIASES}
