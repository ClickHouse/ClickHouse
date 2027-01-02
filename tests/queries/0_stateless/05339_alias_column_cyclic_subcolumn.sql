-- An ALIAS column must not read itself through a subcolumn, directly or through other ALIAS columns.

CREATE TABLE t1 (c0 Int32, c5 String ALIAS c5.size) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, c5 String ALIAS `c5.size`) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, a String ALIAS toString(b.size), b String ALIAS a) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, b String ALIAS a, a String ALIAS toString(b.size)) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, t Tuple(x UInt64) ALIAS tuple(t.x)) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (a Int32, `a.b` Tuple(x Int32) ALIAS tuple(`a.b.x`)) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (src Array(Tuple(hash String)), x Tuple(foo Tuple(hash String)) ALIAS tuple(tuple(concat(`x.foo`.hash, arrayStringConcat(arrayMap(`x.foo` -> `x.foo`.hash, src)))))) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, a Array(Tuple(x UInt64)) ALIAS n, `n.x` Array(UInt64) ALIAS a.x) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t1 (c0 Int32, a Array(UInt32) ALIAS arrayEnumerate(n), `n.x.y` Array(UInt32) ALIAS a) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }

CREATE TABLE dst (c0 Int32, c5 String) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv TO dst (c0 Int32, c5 String ALIAS `c5.size`) AS SELECT 1 AS c0, 'a' AS c5; -- { serverError CYCLIC_ALIASES }

-- The structure of a table function is not checked: the other columns can be read.
SELECT c0 FROM format(CSV, 'c0 Int32, c5 String ALIAS c5.size', '1');

CREATE TABLE t0 (c0 Int32) ENGINE = Memory;
ALTER TABLE t0 ADD COLUMN c5 String ALIAS c5.size; -- { serverError CYCLIC_ALIASES }

CREATE TABLE t3 (c0 Int32, a String ALIAS toString(b.size), b String) ENGINE = Memory;
ALTER TABLE t3 MODIFY COLUMN b String ALIAS a; -- { serverError CYCLIC_ALIASES }

-- With the new type of `a`, `a.x.y` in the unchanged expression of `b` reads `a` and not `a.x`.
CREATE TABLE t3_type (p UInt8, a String ALIAS toString(b), `a.x` Tuple(y UInt64) ALIAS tuple(p), b UInt64 ALIAS a.x.y) ENGINE = Memory;
INSERT INTO t3_type (p) VALUES (6);
ALTER TABLE t3_type MODIFY COLUMN a Tuple(x Tuple(y UInt64)); -- { serverError CYCLIC_ALIASES }
SELECT b FROM t3_type;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (c0 Int32, c5 String ALIAS `c5.size`) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- Not cycles.
CREATE TABLE t4 (s String, a UInt64 ALIAS s.size, b String ALIAS 'abc', c UInt64 ALIAS b.size) ENGINE = Memory;
INSERT INTO t4 (s) VALUES ('hello');
SELECT a, b, c FROM t4;

CREATE TABLE t4_copy ENGINE = Memory AS t4;
INSERT INTO t4_copy (s) VALUES ('hi');
SELECT a, b, c FROM t4_copy;

CREATE TABLE t5 (`n.x` UInt64, n String ALIAS toString(`n.x`)) ENGINE = Memory;
INSERT INTO t5 VALUES (7);
SELECT n FROM t5;

CREATE TABLE t6 (a Tuple(b Int32), `a.c` Int32 ALIAS a.b) ENGINE = Memory;
INSERT INTO t6 VALUES (tuple(8));
SELECT `a.c` FROM t6;

CREATE TABLE t7 (id Int32, a Tuple(x Int32) DEFAULT tuple(b.x), b Tuple(x Int32) DEFAULT tuple(a.x)) ENGINE = Memory;
INSERT INTO t7 (id, a) VALUES (1, tuple(9));
SELECT * FROM t7;

CREATE TABLE t8 (src Array(Tuple(hash String)), x Tuple(foo Tuple(hash String)) ALIAS tuple(arrayFirst(`x.foo` -> length(`x.foo`.hash) > 0, src))) ENGINE = Memory;
INSERT INTO t8 (src) VALUES ([tuple(''), tuple('ab')]);
SELECT x FROM t8;

CREATE TABLE t9 (`n.x` UInt64, n Tuple(x UInt64) ALIAS tuple(`n.x`)) ENGINE = Memory;
INSERT INTO t9 VALUES (7);
SELECT n FROM t9;

CREATE TABLE t10 (s Array(UInt64), `n.x` Array(UInt64) ALIAS s, a Array(Tuple(x UInt64)) ALIAS n) ENGINE = Memory;
INSERT INTO t10 (s) VALUES ([3, 4]);
SELECT a FROM t10;

CREATE TABLE t11 (n Array(Tuple(x UInt64)), `n.x` Array(UInt64) ALIAS a.x, a Array(Tuple(x UInt64)) ALIAS n) ENGINE = Memory;
INSERT INTO t11 (n) VALUES ([tuple(5)]);
SELECT a, `n.x` FROM t11;

-- `a.x.y` is a subcolumn of the stored column `a.x`, and not of `a`.
CREATE TABLE t12 (p UInt64, `a.x` Tuple(y UInt64), a Tuple(x Tuple(y UInt64)) ALIAS tuple(tuple(a.x.y))) ENGINE = Memory;
INSERT INTO t12 VALUES (1, tuple(7));
SELECT a FROM t12;
ALTER TABLE t12 MODIFY COLUMN `a.x` Tuple(y UInt64) ALIAS tuple(p); -- { serverError CYCLIC_ALIASES }
SELECT a FROM t12;

CREATE TABLE t13 (p UInt8, `a.x` Tuple(y UInt64) EPHEMERAL, a Tuple(x Tuple(y UInt64)) ALIAS tuple(tuple(a.x.y)), m String MATERIALIZED toString(a)) ENGINE = Memory;
INSERT INTO t13 (p, `a.x`) VALUES (1, tuple(8));
SELECT m FROM t13;

-- `n` is rebuilt from `n.x` only: `n.x.y` has the name of a subcolumn of `n.x`.
CREATE TABLE t14 (`n.x` Array(Tuple(y UInt64)), `n.x.y` Array(UInt64) ALIAS a.x.y, a Array(Tuple(x Tuple(y UInt64))) ALIAS n) ENGINE = Memory;
INSERT INTO t14 (`n.x`) VALUES ([tuple(7)]);
SELECT a, `n.x.y` FROM t14;

DROP TABLE dst, t0, t3, t3_type, t4, t4_copy, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14;
