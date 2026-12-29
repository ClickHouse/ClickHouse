-- https://github.com/ClickHouse/ClickHouse/issues/138754
-- Omitted Nested members get arrays of the same size as a sibling computed from its DEFAULT.

DROP TABLE IF EXISTS t_nested_default;
DROP TABLE IF EXISTS t_nested_default_dst;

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

-- A NULL given for an EPHEMERAL column that the source reads becomes its default, whatever the order of the members.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.b` Array(UInt8),
    `n.a` Array(UInt8) DEFAULT if(isNull(x), [1], [2, 3]),
    x UInt8 EPHEMERAL 0
)
ENGINE = Memory;

INSERT INTO t_nested_default (k, x) SELECT 1, CAST(NULL AS Nullable(UInt8)) SETTINGS insert_null_as_default = 1;

SELECT k, n.a, n.b FROM t_nested_default;

DROP TABLE t_nested_default;

CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT if(isNull(x), [1], [2, 3]),
    `n.b` Array(UInt8),
    x UInt8 EPHEMERAL 0
)
ENGINE = Memory;

INSERT INTO t_nested_default (k, x) SELECT 1, CAST(NULL AS Nullable(UInt8)) SETTINGS insert_null_as_default = 1;

SELECT k, n.a, n.b FROM t_nested_default;

DROP TABLE t_nested_default;

-- A source that reads the whole structure does not give the sizes, so the members stay empty as before.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT getSubcolumn(n, 'b'),
    `n.b` Array(UInt8)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT k, n.a, n.b FROM t_nested_default;

DROP TABLE t_nested_default;

-- A column that reads the whole structure leaves it without a size source as before: the members stay empty with an empty
-- source, and the insert is rejected with a nonempty one.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [],
    `n.b` Array(UInt8),
    b_len UInt64 MATERIALIZED length(getSubcolumn(n, 'b'))
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1);

SELECT k, n.a, n.b, b_len FROM t_nested_default;

DROP TABLE t_nested_default;

CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8),
    b_len UInt64 MATERIALIZED length(getSubcolumn(n, 'b'))
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (1); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

DROP TABLE t_nested_default;

-- A member not read from a Buffer table does not give the sizes: its stored value may differ from its default.
CREATE TABLE t_nested_default_dst (k UInt8, `n.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_nested_default_dst VALUES (1, []);

CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8)
)
ENGINE = Buffer(currentDatabase(), t_nested_default_dst, 1, 10, 100, 10000, 100000, 1000000, 10000000);

SELECT k, n.b FROM t_nested_default;
SELECT k, n.a, n.b FROM t_nested_default;

DROP TABLE t_nested_default;
DROP TABLE t_nested_default_dst;

-- A source that reads a column given with a NULL whose default reads an omitted member does not give the sizes.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT range(x),
    `n.b` Array(UInt8),
    x UInt8 DEFAULT length(`n.b`)
)
ENGINE = Memory;

INSERT INTO t_nested_default (k, x) SELECT 1, CAST(NULL AS Nullable(UInt8)) SETTINGS insert_null_as_default = 1;
INSERT INTO t_nested_default (k, x) SELECT 2, CAST(0 AS Nullable(UInt8)) SETTINGS insert_null_as_default = 1;

-- A value given for `x` that is not Nullable is not replaced by its default, so the source gives the sizes.
INSERT INTO t_nested_default (k, x) VALUES (3, 2);

SELECT k, n.a, n.b, x FROM t_nested_default ORDER BY k;

DROP TABLE t_nested_default;

-- The filled member takes the default of its element type, also one with no literal of its own like QBit.
CREATE TABLE t_nested_default
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT range(k),
    `n.b` Array(QBit(Float32, 16))
)
ENGINE = Memory;

INSERT INTO t_nested_default (k) VALUES (0), (2);

SELECT k, n.a, n.b FROM t_nested_default ORDER BY k;

DROP TABLE t_nested_default;
