-- With share_nested_offsets = 0 the arrays `n.a`, `n.b` have independent sizes, so `n` does not name a Nested of them.

SET flatten_nested = 1;

DROP TABLE IF EXISTS t0;
DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t0_scalar;
DROP TABLE IF EXISTS t0_create;

CREATE TABLE t0 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO t0 VALUES (1, [3, 4], ['x', 'y']), (2, [5], ['p', 'q']);

SELECT k, n.a, n.b FROM t0 ORDER BY k;
SELECT n FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT toString(n) FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT t.n FROM t0 AS t; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM t0 WHERE length(n) > 0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM t0 ARRAY JOIN n; -- { serverError UNKNOWN_IDENTIFIER }

ALTER TABLE t0 ADD COLUMN c String DEFAULT toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String MATERIALIZED toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String ALIAS toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String DEFAULT 'x';
ALTER TABLE t0 MODIFY COLUMN c String DEFAULT toString(n); -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String), c String DEFAULT toString(n))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
EXISTS TABLE t0_create;

-- A scalar `n` next to `n.a` is a column of its own.
CREATE TABLE t0_scalar (n UInt32, `n.a` Array(String), c String DEFAULT toString(n)) ENGINE = MergeTree ORDER BY n SETTINGS share_nested_offsets = 0;
INSERT INTO t0_scalar (n, `n.a`) VALUES (7, ['z']);
SELECT n, c FROM t0_scalar;

-- With shared offsets `n` is the Nested.
CREATE TABLE t1 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO t1 VALUES (1, [3, 4], ['x', 'y']);
SELECT n FROM t1;
SELECT k FROM t1 ARRAY JOIN n ORDER BY k;
SELECT toString(n) FROM t1;
ALTER TABLE t1 ADD COLUMN c String DEFAULT toString(n);

-- A storage that reads exactly one such table takes its setting.
DROP TABLE IF EXISTS t0_alias;
DROP TABLE IF EXISTS t1_alias;
DROP TABLE IF EXISTS t0_src;
DROP TABLE IF EXISTS t0_mv;
DROP TABLE IF EXISTS t0_rmv;
DROP TABLE IF EXISTS t0_buffer;

CREATE TABLE t0_alias ENGINE = Alias('t0');
SELECT n FROM t0_alias; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t1_alias ENGINE = Alias('t1');
SELECT n FROM t1_alias;

CREATE TABLE t0_src (k UInt64, `n.a` Array(UInt64), `n.b` Array(String)) ENGINE = Null;
CREATE MATERIALIZED VIEW t0_mv TO t0 AS SELECT k, `n.a`, `n.b` FROM t0_src;
SELECT n FROM t0_mv; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW t0_rmv REFRESH EVERY 1 YEAR APPEND TO t0 EMPTY AS SELECT k, `n.a`, `n.b` FROM t0_src;
SELECT n FROM t0_rmv; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW t0_rmv_n REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY AS SELECT n FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW t0_mv_n ENGINE = Memory AS SELECT n FROM t0; -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t0_buffer AS t0 ENGINE = Buffer(currentDatabase(), t0, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT n FROM t0_buffer; -- { serverError UNKNOWN_IDENTIFIER }

-- The lazy stand-in of a table in a `lazy_load_tables` database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.l0 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.l1 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.l0 VALUES (1, [3, 4], ['x', 'y']);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.l1 VALUES (1, [3, 4], ['x', 'y']);
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT n FROM {CLICKHOUSE_DATABASE_1:Identifier}.l0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT n FROM {CLICKHOUSE_DATABASE_1:Identifier}.l1;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

DROP TABLE t0_rmv;
DROP TABLE t0_mv;
DROP TABLE t0_src;
DROP TABLE t0_buffer;
DROP TABLE t0_alias;
DROP TABLE t1_alias;
DROP TABLE t0;
DROP TABLE t1;
DROP TABLE t0_scalar;
