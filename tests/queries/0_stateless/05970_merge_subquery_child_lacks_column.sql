-- Tags: shard

-- A `Merge` read inside a subquery, CTE, view or `UNION ALL` branch, with a `Distributed` child
-- that lacks one of the read columns: every query must return what the same read returns at top level.

DROP TABLE IF EXISTS t_r;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS t_x;
DROP TABLE IF EXISTS t_dist_s;
DROP TABLE IF EXISTS t_m;
DROP TABLE IF EXISTS t_ms;
DROP VIEW IF EXISTS v_window;

CREATE TABLE t_r (id UInt64, b UInt8, n Nullable(UInt8), `x.y` UInt8, m Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_s (id UInt64, n UInt8, m UInt8) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_x (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_r VALUES (1, 5, NULL, 7, NULL);
INSERT INTO t_s VALUES (10, 1, 8), (11, 2, 9);
INSERT INTO t_x VALUES (1), (10);
CREATE TABLE t_dist_s AS t_s ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_s);
CREATE TABLE t_m (id UInt64, b UInt8, n Nullable(UInt8), m Nullable(UInt8)) ENGINE = Merge(currentDatabase(), '^t_(r|dist_s)$');
CREATE TABLE t_ms (id UInt64, n UInt8) ENGINE = Merge(currentDatabase(), '^t_dist_s$');
CREATE VIEW v_window AS SELECT id, b, count() OVER () AS c FROM t_m;

-- { echoOn }

SELECT * FROM (SELECT id, b, count() OVER () AS c FROM merge(currentDatabase(), '^t_(r|dist_s)$')) ORDER BY id;
SELECT * FROM (SELECT id, b, count() OVER () AS c FROM t_m) ORDER BY id;
WITH q AS (SELECT id, b, count() OVER () AS c FROM t_m) SELECT * FROM q ORDER BY id;
SELECT * FROM v_window ORDER BY id;
SELECT * FROM (SELECT k AS id, 0 AS b, 0 AS c FROM t_x WHERE 0 UNION ALL SELECT id, b, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT * FROM (SELECT id, b, count() OVER () AS c FROM t_m)) ORDER BY id;
SELECT * FROM (SELECT id, b, row_number() OVER (ORDER BY id) AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, b, row_number() OVER (ORDER BY arrayMap(`__table1.y` -> `__table1.y` + id, [1])) AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, b, row_number() OVER (ORDER BY arrayMap(`__table999.id` -> `__table999.id` + id, [1])) AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, b, row_number() OVER (ORDER BY arrayMap(`__table5.id` -> `__table5.id` + id, [1])) AS c, row_number() OVER (ORDER BY arrayMap(`__table6.id` -> `__table6.id` + id, [1]) DESC) AS d FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, b + 1 AS y, sum(id) OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, b FROM t_m ORDER BY id) ORDER BY id;
SELECT * FROM (SELECT id, b FROM t_m ORDER BY id LIMIT 1 BY id) ORDER BY id;
SELECT x.k, s.b, s.c FROM t_x AS x INNER JOIN (SELECT id, b, count() OVER () AS c FROM t_m) AS s ON x.k = s.id ORDER BY x.k;
SELECT * FROM (SELECT id, b, count() OVER () AS c FROM merge(currentDatabase(), '^t_(r|ms)$')) ORDER BY id;
SELECT * FROM (SELECT (SELECT max(k) FROM t_x) AS mk, id, b, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id AS `__table1.x`, b, count() OVER () AS c FROM t_m) ORDER BY 1;
SELECT * FROM (SELECT id, n.null AS x, n, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, n.null AS x, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT n.null AS x, id, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, `x.y`, count() OVER () AS c FROM merge(currentDatabase(), '^t_(r|dist_s)$')) ORDER BY id;
SELECT * FROM (SELECT id, n.null AS x, NOT m.null AS y, sum(toUInt64(y)) OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT n.null AS x, id, sum(toUInt64(x)) OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, m, n.null + m.null AS x, NOT m.null AS y, sum(toUInt64(y)) OVER () AS c FROM t_m) ORDER BY id;

-- The child returns its columns in another order, or computes the subcolumn itself, at top level.
SELECT id, n.null AS x, NOT m.null AS y, sum(toUInt64(y)) OVER () AS c FROM t_m ORDER BY id;
SELECT id, n, n.null, n.null + 1 AS x FROM t_m ORDER BY id;

-- Already right before the fix.
SELECT id, b, count() OVER () AS c FROM t_m ORDER BY id;
SELECT * FROM (SELECT id, n, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT * FROM (SELECT id, sum(b) AS s FROM t_m GROUP BY id) ORDER BY id;
SELECT * FROM (SELECT id, _table = 't_r' AS from_r, count() OVER () AS c FROM t_m) ORDER BY id;
SELECT k FROM t_x WHERE k IN (SELECT id FROM (SELECT id, b, count() OVER () AS c FROM t_m)) ORDER BY k;
SELECT * FROM (SELECT id AS `__table1.id`, id + 1 AS `__table1.y`, count() OVER () AS c FROM merge(currentDatabase(), '^t_dist_s$')) ORDER BY 1;
SELECT * FROM (SELECT id, n, n.null, n.null + 1 AS x FROM merge(currentDatabase(), '^t_(r|dist_s)$') ORDER BY id) ORDER BY id;

-- { echoOff }

DROP VIEW v_window;
DROP TABLE t_ms;
DROP TABLE t_m;
DROP TABLE t_dist_s;
DROP TABLE t_x;
DROP TABLE t_s;
DROP TABLE t_r;
