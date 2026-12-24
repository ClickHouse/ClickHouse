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

-- Swapping the names `x` and `y` after setting `a DEFAULT y` stores `a DEFAULT x` and `y DEFAULT a`: the check of the
-- defaults leaves the expressions of the `ALTER` as they are.
CREATE TABLE table_with_cyclic_defaults_tuple_subcolumns (a UInt32, x UInt32 DEFAULT a, y UInt32) ENGINE = Memory;
ALTER TABLE table_with_cyclic_defaults_tuple_subcolumns MODIFY COLUMN a DEFAULT y, RENAME COLUMN x TO t, RENAME COLUMN y TO x, RENAME COLUMN t TO y;
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'table_with_cyclic_defaults_tuple_subcolumns' ORDER BY position;
DROP TABLE table_with_cyclic_defaults_tuple_subcolumns;
