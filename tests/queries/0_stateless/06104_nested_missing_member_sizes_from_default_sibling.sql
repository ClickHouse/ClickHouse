-- https://github.com/ClickHouse/ClickHouse/issues/138754
-- Omitted Nested members get arrays of the same size as a sibling computed from its DEFAULT.

DROP TABLE IF EXISTS t_nested_default;

CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8),
    `n.c` Array(String)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);
INSERT INTO t_nested_default (k, `n.a`) VALUES (2, [3, 4, 5]);

SELECT k, n.a, n.b, n.c FROM t_nested_default ORDER BY k;

DROP TABLE t_nested_default;

-- Columns computed from an omitted member see its filled value.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8),
    `n.c` Array(UInt8) DEFAULT `n.b`,
    b_len UInt64 MATERIALIZED length(`n.b`)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);
INSERT INTO t_nested_default (k, `n.a`) VALUES (2, [3, 4, 5]);

SELECT k, n.a, n.b, n.c, b_len FROM t_nested_default ORDER BY k;

DROP TABLE t_nested_default;

-- A default that reads an omitted member by its unquoted name keeps it as before.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [],
    `n.b` Array(UInt8),
    `n.c` Array(UInt8) DEFAULT n.b,
    b_len UInt64 MATERIALIZED length(n.b)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT k, n.a, n.b, n.c, b_len FROM t_nested_default;

DROP TABLE t_nested_default;

-- A member whose default reads an omitted member does not give the sizes, so the insert is rejected as before.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT arrayConcat(`n.b`, [1]),
    `n.b` Array(UInt8)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

DROP TABLE t_nested_default;

-- Without shared offsets the members are independent.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8)
)
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT k, n.a, n.b FROM t_nested_default;

DROP TABLE t_nested_default;

-- A standalone array named like the Nested prefix is not a member and stays empty.
CREATE TABLE t_nested_default
(
    k UInt8,
    n Array(UInt8),
    `n.a` Array(UInt8) DEFAULT [1, 2]
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT n, `n.a` FROM t_nested_default;

DROP TABLE t_nested_default;

CREATE TABLE t_nested_default
(
    k UInt8,
    n Array(UInt8) DEFAULT [1, 2],
    `n.a` Array(UInt8)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT n, `n.a` FROM t_nested_default;

DROP TABLE t_nested_default;
