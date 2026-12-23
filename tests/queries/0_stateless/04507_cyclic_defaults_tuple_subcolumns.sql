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
