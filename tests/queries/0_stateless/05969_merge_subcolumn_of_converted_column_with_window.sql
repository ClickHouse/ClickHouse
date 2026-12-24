-- Tags: shard, log-engine
-- A subcolumn of a `Merge` column read above `FetchColumns` (a `Distributed` child plus a window) is not its parent column.

DROP TABLE IF EXISTS t_r;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_l2;
DROP TABLE IF EXISTS t_dist_r;
DROP TABLE IF EXISTS t_dist_s;
DROP TABLE IF EXISTS t_m;
DROP TABLE IF EXISTS t_q1;
DROP TABLE IF EXISTS t_q2;
DROP TABLE IF EXISTS t_qm;

CREATE TABLE t_r (id UInt64, b UInt8, n Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_s (id UInt64, n UInt8) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_l (id UInt64, n Nullable(UInt8)) ENGINE = StripeLog;
CREATE TABLE t_l2 (id UInt64, n UInt8) ENGINE = StripeLog;
INSERT INTO t_r VALUES (1, 5, NULL);
INSERT INTO t_s VALUES (10, 1), (11, 2);
INSERT INTO t_l VALUES (5, NULL), (6, 3);
INSERT INTO t_l2 VALUES (7, 4);
CREATE TABLE t_dist_r AS t_r ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_r);
CREATE TABLE t_dist_s AS t_s ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_s);
CREATE TABLE t_m (id UInt64, n Nullable(UInt8)) ENGINE = Merge(currentDatabase(), '^t_(s|dist_r)$');

SELECT id, n.null, count() OVER () FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT id, n.null, id IN (SELECT id FROM t_s), count() OVER () FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT id, n.null, count() OVER () FROM t_m ORDER BY id;
SELECT id, n.null, count() OVER () FROM merge(currentDatabase(), '^t_(l|dist_r)$') ORDER BY id;
SELECT id, n.null, count() OVER () FROM merge(currentDatabase(), '^t_(l2|dist_r)$') ORDER BY id;

SELECT id, n.null FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT id, n.null, count() OVER (PARTITION BY n.null) FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT id, n.null, n, count() OVER () FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT id, n.null, b, count() OVER () FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id;
SELECT * FROM (SELECT id, n.null AS x, n, count() OVER () AS c FROM merge(currentDatabase(), '^t_(r|dist_r)$')) ORDER BY id;

-- Read at `FetchColumns`, the header has storage names: `__table1.foo` is a subcolumn of the column `__table1`, not the column `foo`.
CREATE TABLE t_q1 (k UInt8, `__table1` Tuple(UInt8), foo UInt8) ENGINE = Memory;
CREATE TABLE t_q2 (k UInt8, `__table1` Tuple(foo UInt8), foo UInt8) ENGINE = Memory;
INSERT INTO t_q1 VALUES (1, (5), 2);
INSERT INTO t_q2 VALUES (2, (7), 3);
CREATE TABLE t_qm (k UInt8, `__table1` Tuple(foo UInt8), foo UInt8) ENGINE = Merge(currentDatabase(), '^t_q(1|2)$');
SELECT k, `__table1.foo`, foo FROM t_qm ORDER BY k;

DROP TABLE t_qm;
DROP TABLE t_q2;
DROP TABLE t_q1;
DROP TABLE t_m;
DROP TABLE t_dist_s;
DROP TABLE t_dist_r;
DROP TABLE t_l2;
DROP TABLE t_l;
DROP TABLE t_s;
DROP TABLE t_r;
