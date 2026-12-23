-- A materialized view refers to its source by name, and a rename of the source does not rewrite the view.
-- So the subscription of the view stays on the old name of the source.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_new;
DROP TABLE IF EXISTS t_old;
DROP TABLE IF EXISTS v;
DROP TABLE IF EXISTS s;
DROP TABLE IF EXISTS r;

-- 1. A table swap with two renames: the view reads from the table that has the name `t` now.
-- https://github.com/ClickHouse/ClickHouse/issues/142726
CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT n FROM t;

CREATE TABLE t_new (n UInt64) ENGINE = MergeTree ORDER BY n;
RENAME TABLE t TO t_old, t_new TO t;

SELECT 'swap, views of', name, dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name IN ('t', 't_old') ORDER BY name;

INSERT INTO t VALUES (1);
INSERT INTO t_old VALUES (2);
SELECT 'swap, rows in dst', groupArray(n) FROM (SELECT n FROM dst ORDER BY n);

-- 2. A rename and a rename back.
RENAME TABLE t TO t_new;
RENAME TABLE t_new TO t;
INSERT INTO t VALUES (3);
SELECT 'rename back, rows in dst', groupArray(n) FROM (SELECT n FROM dst ORDER BY n);

-- 3. A drop of the view after a rename of its source leaves no subscription behind.
-- https://github.com/ClickHouse/ClickHouse/issues/140257
CREATE TABLE s (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW v ENGINE = MergeTree ORDER BY n AS SELECT n FROM s;
RENAME TABLE s TO r;
DROP TABLE v SYNC;

-- A table that takes the name of the dropped view is not a target of inserts into the renamed source.
CREATE TABLE v (n UInt64) ENGINE = MergeTree ORDER BY n;
SELECT 'drop, views of', name, dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'r';
INSERT INTO r VALUES (5);
SELECT 'drop, rows in r and v', (SELECT count() FROM r), (SELECT count() FROM v);

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE t;
DROP TABLE t_old;
DROP TABLE v;
DROP TABLE r;
