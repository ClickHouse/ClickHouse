-- insert_null_as_default replaces a NULL that INSERT SELECT writes into a non-Nullable EPHEMERAL column with its default.

SET insert_null_as_default = 1;

DROP TABLE IF EXISTS t_eph_null;
DROP TABLE IF EXISTS t_eph;
DROP TABLE IF EXISTS t_eph_rows;
DROP TABLE IF EXISTS t_eph_chain;
DROP TABLE IF EXISTS t_eph_lc;
DROP TABLE IF EXISTS t_eph_nullable;
DROP TABLE IF EXISTS t_eph_tuple;
DROP TABLE IF EXISTS t_tuple;

-- The cases of the issue: INSERT SELECT gives the same result as INSERT VALUES.
CREATE TABLE t_eph_null (e Int32 EPHEMERAL 10, y Nullable(Int32) DEFAULT e + 1) ENGINE = Memory;
INSERT INTO t_eph_null (e) VALUES (NULL);
INSERT INTO t_eph_null (e) SELECT CAST(NULL, 'Nullable(Int32)');
SELECT y FROM t_eph_null ORDER BY ALL;

CREATE TABLE t_eph (e Int32 EPHEMERAL 10, y Int32 DEFAULT e + 1) ENGINE = Memory;
INSERT INTO t_eph (e) SELECT CAST(NULL, 'Nullable(Int32)');
-- A NULL inserted into `y` itself is replaced by its default, which reads `e`.
INSERT INTO t_eph (e, y) SELECT CAST(NULL, 'Nullable(Int32)'), CAST(NULL, 'Nullable(Int32)');
SELECT y FROM t_eph ORDER BY ALL;
INSERT INTO t_eph (e) SELECT CAST(NULL, 'Nullable(Int32)') SETTINGS insert_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

-- Per row, with DEFAULT and MATERIALIZED columns, in MergeTree.
CREATE TABLE t_eph_rows (id UInt64, e Int32 EPHEMERAL 10, y Int32 DEFAULT e + 1, z Int32 MATERIALIZED e * 2) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_eph_rows (id, e) SELECT number, if(number = 1, NULL, number::Int32) FROM numbers(3);
SELECT id, y, z FROM t_eph_rows ORDER BY id;

-- An EPHEMERAL column whose default reads another EPHEMERAL column.
CREATE TABLE t_eph_chain (e1 Int32 EPHEMERAL 10, e2 Int32 EPHEMERAL e1 * 2, y Int32 DEFAULT e2 + 1) ENGINE = Memory;
INSERT INTO t_eph_chain (e1, e2) SELECT CAST(NULL, 'Nullable(Int32)'), CAST(NULL, 'Nullable(Int32)');
INSERT INTO t_eph_chain (e1, e2) SELECT 5, CAST(NULL, 'Nullable(Int32)');
SELECT y FROM t_eph_chain ORDER BY ALL;

-- LowCardinality(Nullable) source.
CREATE TABLE t_eph_lc (e LowCardinality(String) EPHEMERAL 'default', y String DEFAULT concat(e, '!')) ENGINE = Memory;
INSERT INTO t_eph_lc (e) SELECT CAST(NULL, 'LowCardinality(Nullable(String))');
SELECT y FROM t_eph_lc;

-- A Nullable EPHEMERAL column keeps its NULL, as with INSERT VALUES.
CREATE TABLE t_eph_nullable (e Nullable(Int32) EPHEMERAL 10, y Int32 DEFAULT ifNull(e, -1) + 1) ENGINE = Memory;
INSERT INTO t_eph_nullable (e) SELECT CAST(NULL, 'Nullable(Int32)');
INSERT INTO t_eph_nullable (e) VALUES (NULL);
SELECT y FROM t_eph_nullable;

-- A default that reads a subcolumn of the column the NULL is inserted into.
CREATE TABLE t_eph_tuple (e Tuple(x Int32) EPHEMERAL tuple(10), y Nullable(Int32) DEFAULT e.x + 1) ENGINE = Memory;
INSERT INTO t_eph_tuple (e) SELECT CAST(NULL, 'Nullable(Tuple(x Int32))');
INSERT INTO t_eph_tuple (e) VALUES (NULL);
SELECT y FROM t_eph_tuple ORDER BY ALL;

CREATE TABLE t_tuple (t Tuple(x Int32) DEFAULT tuple(10), y Nullable(Int32) DEFAULT t.x + 1) ENGINE = Memory;
INSERT INTO t_tuple (t) SELECT CAST(NULL, 'Nullable(Tuple(x Int32))');
SELECT t, y FROM t_tuple;

DROP TABLE t_eph_null;
DROP TABLE t_eph;
DROP TABLE t_eph_rows;
DROP TABLE t_eph_chain;
DROP TABLE t_eph_lc;
DROP TABLE t_eph_nullable;
DROP TABLE t_eph_tuple;
DROP TABLE t_tuple;
