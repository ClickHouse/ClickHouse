-- With share_nested_offsets = 0 the arrays `n.a`, `n.b` have independent sizes, so `n` does not name a Nested of them.

SET flatten_nested = 1;

DROP TABLE IF EXISTS t0;
DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t0_scalar;
DROP TABLE IF EXISTS t0_create;
DROP TABLE IF EXISTS t0_proj;

CREATE TABLE t0 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO t0 VALUES (1, [3, 4], ['x', 'y']), (2, [5], ['p', 'q']);

SELECT k, n.a, n.b FROM t0 ORDER BY k;
SELECT n FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT toString(n) FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT t.n FROM t0 AS t; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM t0 WHERE length(n) > 0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM t0 ARRAY JOIN n; -- { serverError UNKNOWN_IDENTIFIER }
SELECT count() FROM mergeTreeAnalyzeIndexes(currentDatabase(), t0, length(n) > 0); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_proj (k UInt64, n Nested(a UInt64, b String), PROJECTION p (SELECT k, `n.a`, `n.b` ORDER BY k))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO t0_proj VALUES (1, [3, 4], ['x']);
SELECT n FROM mergeTreeProjection(currentDatabase(), t0_proj, p); -- { serverError UNKNOWN_IDENTIFIER }
SELECT `n.a`, `n.b` FROM mergeTreeProjection(currentDatabase(), t0_proj, p);
SELECT n FROM loop(currentDatabase(), t0) LIMIT 1; -- { serverError UNKNOWN_IDENTIFIER }

ALTER TABLE t0 ADD COLUMN c String DEFAULT toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String MATERIALIZED toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String ALIAS toString(n); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN c String DEFAULT 'x';
ALTER TABLE t0 MODIFY COLUMN c String DEFAULT toString(n); -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String), c String DEFAULT toString(n))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
EXISTS TABLE t0_create;
CREATE TEMPORARY TABLE t0_tmp (k UInt64, n Nested(a UInt64, b String), c String DEFAULT toString(n))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN m Nested(a UInt64, b String), ADD COLUMN d String DEFAULT toString(m); -- { serverError UNKNOWN_IDENTIFIER }

-- Neither do the keys, skip indexes, projections, TTL, constraints and mutations of the table.
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String))
    ENGINE = MergeTree ORDER BY (k, n) SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String))
    ENGINE = MergeTree ORDER BY k PARTITION BY length(n) SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String), INDEX i length(n) TYPE minmax)
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String), PROJECTION p (SELECT k, n ORDER BY k))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String))
    ENGINE = MergeTree ORDER BY k TTL toDateTime(length(n)) SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String))
    ENGINE = MergeTree ORDER BY k TTL toDateTime(k) DELETE WHERE length(n) > 1 SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t0_create (k UInt64, n Nested(a UInt64, b String), CONSTRAINT c CHECK length(n) < 5)
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD INDEX i length(n) TYPE minmax; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD PROJECTION p (SELECT k, n ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD COLUMN z UInt64, MODIFY ORDER BY (k, length(n)); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 MODIFY TTL toDateTime(length(n)); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD CONSTRAINT c CHECK length(n) < 5; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 UPDATE c = toString(n) WHERE 1; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 DELETE WHERE length(n) > 5; -- { serverError UNKNOWN_IDENTIFIER }

-- A row policy of the table, read directly and through `merge`.
CREATE ROW POLICY t0_policy ON t0 USING length(n) = 1 TO ALL;
SELECT k FROM t0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM merge(currentDatabase(), '^t0$'); -- { serverError UNKNOWN_IDENTIFIER }
DROP ROW POLICY t0_policy ON t0;

-- Without flattening `n` is a stored column, so a default can read it.
DROP TABLE IF EXISTS t0_not_flattened;
SET flatten_nested = 0;
CREATE TABLE t0_not_flattened (k UInt64, n Nested(a UInt64, b String), c String DEFAULT toString(n))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
SET flatten_nested = 1;
INSERT INTO t0_not_flattened (k, n) VALUES (1, [(3, 'x')]);
SELECT c FROM t0_not_flattened;
DROP TABLE t0_not_flattened;

-- A table function is not executed by CREATE or ALTER, also behind another table.
DROP TABLE IF EXISTS t0_lazy;
DROP TABLE IF EXISTS t0_lazy_buffer;
DROP TABLE IF EXISTS t0_lazy_mv;
CREATE TABLE t0_lazy (x UInt64 DEFAULT 1) AS file(currentDatabase() || '_06412_missing.csv', 'CSV');
CREATE TABLE t0_lazy_buffer (x UInt64 DEFAULT 1) ENGINE = Buffer(currentDatabase(), t0_lazy, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
ALTER TABLE t0_lazy_buffer ADD COLUMN y UInt64 DEFAULT 1;
CREATE MATERIALIZED VIEW t0_lazy_mv TO t0_lazy (x UInt64 DEFAULT 1) AS SELECT k AS x FROM t0;
DROP TABLE t0_lazy_mv;
DROP TABLE t0_lazy_buffer;
DROP TABLE t0_lazy;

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
SELECT count() FROM (SELECT n FROM loop(currentDatabase(), t1) LIMIT 3);
ALTER TABLE t1 ADD COLUMN c String DEFAULT toString(n);
DROP TABLE IF EXISTS t1_def;
CREATE TABLE t1_def (k UInt64, n Nested(a UInt64, b String), PROJECTION p (SELECT k, n ORDER BY k))
    ENGINE = MergeTree ORDER BY (k, n) SETTINGS share_nested_offsets = 1;
INSERT INTO t1_def VALUES (1, [3, 4], ['x', 'y']);
SELECT n FROM t1_def;
DROP TABLE t1_def;

-- `CREATE TABLE ... AS` takes the setting of the new table, not of the source.
DROP TABLE IF EXISTS t1_as;
CREATE TABLE t0_create AS t1 ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t1_as AS t0 ENGINE = MergeTree ORDER BY (k, n);
DROP TABLE t1_as;

-- A storage that reads exactly one such table takes its setting.
DROP TABLE IF EXISTS t0_alias;
DROP TABLE IF EXISTS t1_alias;
DROP TABLE IF EXISTS t0_src;
DROP TABLE IF EXISTS t0_mv;
DROP TABLE IF EXISTS t0_rmv;
DROP TABLE IF EXISTS t0_buffer;
DROP TABLE IF EXISTS t0_alias_buffer;
DROP TABLE IF EXISTS t1_alias_buffer;
DROP TABLE IF EXISTS t0_alias_mv;
DROP TABLE IF EXISTS t0_buffer_def;
DROP TABLE IF EXISTS t1_buffer_def;
DROP TABLE IF EXISTS t0_mv_def;
DROP TABLE IF EXISTS t0_mv_virt;
DROP TABLE IF EXISTS t0_mv_inner;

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
ALTER TABLE t0_buffer ADD COLUMN d String ALIAS toString(n); -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t0_alias_buffer AS t0 ENGINE = Buffer(currentDatabase(), t0_alias, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT n FROM t0_alias_buffer; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0_alias_buffer ADD COLUMN d String ALIAS toString(n); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t1_alias_buffer AS t1 ENGINE = Buffer(currentDatabase(), t1_alias, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT n FROM t1_alias_buffer;
CREATE MATERIALIZED VIEW t0_alias_mv TO t0_alias AS SELECT k, `n.a`, `n.b` FROM t0_src;
SELECT n FROM t0_alias_mv; -- { serverError UNKNOWN_IDENTIFIER }
-- A row policy of such a storage, read directly and through `merge`.
CREATE ROW POLICY t0_policy ON t0_buffer, t0_alias_buffer, t0_mv, t1_alias_buffer USING length(n) = 2 TO ALL;
SELECT k FROM t0_buffer; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM merge(currentDatabase(), '^t0_buffer$'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM merge(currentDatabase(), '^t0_alias_buffer$'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM t0_mv; -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM merge(currentDatabase(), '^t0_mv$'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT k FROM merge(currentDatabase(), '^t1_alias_buffer$');
DROP ROW POLICY t0_policy ON t0_buffer, t0_alias_buffer, t0_mv, t1_alias_buffer;
CREATE ROW POLICY t0_policy ON t0_buffer, t0_mv USING length(n.a) = 2 TO ALL;
SELECT k FROM merge(currentDatabase(), '^t0_(buffer|mv)$');
DROP ROW POLICY t0_policy ON t0_buffer, t0_mv;

-- These have no setting of their own: the definition is accepted, reading the column fails.
CREATE TABLE t0_buffer_def (k UInt64, n Nested(a UInt64, b String), x String ALIAS toString(n))
    ENGINE = Buffer(currentDatabase(), t0, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT x FROM t0_buffer_def; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW t0_mv_def TO t0 (k UInt64, `n.a` Array(UInt64), `n.b` Array(String), x String ALIAS toString(n))
    AS SELECT k, `n.a`, `n.b` FROM t0_src;
SELECT x FROM t0_mv_def; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW t0_mv_virt TO t0 (k UInt64, `n.a` Array(UInt64), `n.b` Array(String), v String DEFAULT toString(_table))
    AS SELECT k, `n.a`, `n.b` FROM t0_src;
CREATE MATERIALIZED VIEW t0_mv_inner (k UInt64, n Nested(a UInt64, b String), x String DEFAULT toString(n))
    ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0 AS SELECT k, `n.a`, `n.b` FROM t0_src; -- { serverError UNKNOWN_IDENTIFIER }
EXISTS TABLE t0_mv_inner;
SET allow_experimental_time_series_table = 1;
-- A refused TimeSeries CREATE keeps the inner tables it created before the refused one: give it a database of its own.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t0_ts ENGINE = TimeSeries TAGS INNER COLUMNS (`n.a` Array(UInt64), `n.b` Array(String), x String ALIAS toString(n))
    TAGS ENGINE = MergeTree PRIMARY KEY metric_name ORDER BY (metric_name, id) SETTINGS share_nested_offsets = 0; -- { serverError UNKNOWN_IDENTIFIER }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE t1_buffer_def (k UInt64, n Nested(a UInt64, b String), x String ALIAS toString(n))
    ENGINE = Buffer(currentDatabase(), t1, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT x FROM t1_buffer_def;

DROP TABLE t0_rmv;
DROP TABLE t0_mv;
DROP TABLE t0_alias_mv;
DROP TABLE t0_mv_virt;
DROP TABLE t0_mv_def;
DROP TABLE t0_src;
DROP TABLE t0_buffer;
DROP TABLE t0_alias_buffer;
DROP TABLE t1_alias_buffer;
DROP TABLE t0_alias;
DROP TABLE t0_buffer_def;
DROP TABLE t1_buffer_def;
DROP TABLE t1_alias;
DROP TABLE t0;
DROP TABLE t1;
DROP TABLE t0_scalar;
DROP TABLE t0_proj;
