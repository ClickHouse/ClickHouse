-- https://github.com/ClickHouse/ClickHouse/issues/138754
-- Nested members omitted in the data of an INSERT without a column list get arrays of the same size as a member with a DEFAULT.

CREATE TABLE t_nested_omitted
(
    k UInt8,
    `n.a` Array(UInt8) DEFAULT [1, 2],
    `n.b` Array(UInt8),
    `n.c` Array(String),
    `n.d` Array(UInt8) DEFAULT `n.b`
)
ENGINE = Memory;

SELECT 'one block';
INSERT INTO t_nested_omitted FORMAT JSONEachRow {"k": 1} {"k": 2, "n.a": [7]} {"k": 3, "n.a": [7], "n.b": [8], "n.c": ["x"], "n.d": [9]} {"k": 4, "n.a": []}

SELECT * FROM t_nested_omitted ORDER BY k;
TRUNCATE TABLE t_nested_omitted;

SELECT 'VALUES';
INSERT INTO t_nested_omitted VALUES (1, DEFAULT, DEFAULT, DEFAULT, DEFAULT);
SELECT * FROM t_nested_omitted;
TRUNCATE TABLE t_nested_omitted;

SELECT 'full column list';
INSERT INTO t_nested_omitted (k, n.a, n.b, n.c, n.d) FORMAT JSONEachRow {"k": 1}

SELECT * FROM t_nested_omitted;
TRUNCATE TABLE t_nested_omitted;

SELECT 'async insert';
INSERT INTO t_nested_omitted SETTINGS async_insert = 1, wait_for_async_insert = 1 FORMAT JSONEachRow {"k": 1} {"k": 2, "n.a": [7]}

SELECT * FROM t_nested_omitted ORDER BY k;
TRUNCATE TABLE t_nested_omitted;

SELECT 'RETURNING';
INSERT INTO t_nested_omitted RETURNING (SELECT k, n.a, n.b FROM t_nested_omitted) FORMAT JSONEachRow {"k": 5}

DROP TABLE t_nested_omitted;

SELECT 'independent members';
CREATE TABLE t_nested_src (k UInt8) ENGINE = Memory;
CREATE TABLE t_nested_independent (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
CREATE MATERIALIZED VIEW mv_nested_independent TO t_nested_independent (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], `n.b` Array(UInt8))
AS SELECT k FROM t_nested_src;

INSERT INTO t_nested_independent FORMAT JSONEachRow {"k": 1}

INSERT INTO mv_nested_independent FORMAT JSONEachRow {"k": 2}

CREATE TABLE t_nested_alias ENGINE = Alias('t_nested_independent');
CREATE TABLE t_nested_alias_mv ENGINE = Alias('mv_nested_independent');
INSERT INTO t_nested_alias FORMAT JSONEachRow {"k": 3}

INSERT INTO t_nested_alias (k) VALUES (4);
INSERT INTO t_nested_alias VALUES (5, [1], [1, 2]);
INSERT INTO t_nested_alias_mv FORMAT JSONEachRow {"k": 6}

SELECT k, n.a, n.b FROM t_nested_independent ORDER BY k;
DROP TABLE t_nested_alias_mv;
DROP TABLE t_nested_alias;
DROP TABLE mv_nested_independent;
DROP TABLE t_nested_independent;

SELECT 'materialized view';
CREATE TABLE t_nested_shared (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
CREATE MATERIALIZED VIEW mv_nested_shared TO t_nested_shared (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], `n.b` Array(UInt8))
AS SELECT k FROM t_nested_src;

INSERT INTO mv_nested_shared FORMAT JSONEachRow {"k": 1}

CREATE TABLE t_nested_alias_shared ENGINE = Alias('t_nested_shared');
INSERT INTO t_nested_alias_shared FORMAT JSONEachRow {"k": 2}

INSERT INTO t_nested_alias_shared VALUES (3, [1], [1, 2]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

SELECT k, n.a, n.b FROM t_nested_shared ORDER BY k;
DROP TABLE t_nested_alias_shared;
DROP TABLE mv_nested_shared;
DROP TABLE t_nested_shared;
DROP TABLE t_nested_src;

SELECT 'empty default';
CREATE TABLE t_nested_omitted (k UInt8, `n.a` Array(UInt8) DEFAULT [], `n.b` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_nested_omitted FORMAT JSONEachRow {"k": 1}

SELECT * FROM t_nested_omitted;
DROP TABLE t_nested_omitted;

SELECT 'rejected';
CREATE TABLE t_nested_omitted (k UInt8, `n.a` Array(UInt8) DEFAULT [1, 2], `n.b` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_nested_omitted VALUES (1, DEFAULT, [5]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
-- `n.a` is not among the inserted columns, so it does not give the sizes.
INSERT INTO t_nested_omitted (k, n.b) VALUES (1, DEFAULT); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT count() FROM t_nested_omitted;
DROP TABLE t_nested_omitted;

SELECT 'default reads the whole structure';
CREATE TABLE t_nested_omitted (k UInt8, `n.a` Array(UInt8) DEFAULT getSubcolumn(n, 'b'), `n.b` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_nested_omitted FORMAT JSONEachRow {"k": 1}

SELECT * FROM t_nested_omitted;
DROP TABLE t_nested_omitted;

SELECT 'sizes differ between rows';
CREATE TABLE t_nested_omitted (k UInt8, `n.a` Array(UInt8) DEFAULT range(k), `n.b` Array(UInt8)) ENGINE = Memory;
INSERT INTO t_nested_omitted FORMAT JSONEachRow {"k": 0} {"k": 2}

SELECT * FROM t_nested_omitted ORDER BY k;
DROP TABLE t_nested_omitted;
