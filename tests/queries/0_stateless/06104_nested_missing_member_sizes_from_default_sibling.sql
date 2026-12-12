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

-- A column computed from an omitted member must not be stored inconsistent with it: the insert is rejected as before.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8),
    b_len UInt64 MATERIALIZED length(`n.b`)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO t_nested_default (k, `n.a`) VALUES (2, [3, 4, 5]);

SELECT k, n.b, b_len FROM t_nested_default ORDER BY k;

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
