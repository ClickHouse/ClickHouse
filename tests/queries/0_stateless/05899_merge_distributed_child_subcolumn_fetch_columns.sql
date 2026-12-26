-- A Merge table reads a Distributed child at FetchColumns. A subcolumn of a column whose type differs between
-- the child and the Merge table must be extracted from that column, not cast from it or defaulted.

DROP TABLE IF EXISTS p_r;
DROP TABLE IF EXISTS p_s;
DROP TABLE IF EXISTS p_dist_s;
DROP TABLE IF EXISTS u_r;
DROP TABLE IF EXISTS u_s;
DROP TABLE IF EXISTS u_dist_s;
DROP TABLE IF EXISTS v_a;
DROP TABLE IF EXISTS v_b;
DROP TABLE IF EXISTS v_dist_b;

-- Another column of a different type keeps ORDER BY from being delegated, so the child is read at FetchColumns.
CREATE TABLE p_r (n Nullable(UInt8), t Tuple(x UInt8, y String)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE p_s (n UInt8, t Tuple(x UInt16, y String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO p_r VALUES (NULL, (3, 'p'));
INSERT INTO p_s VALUES (1, (4, 'q')), (2, (5, 'r'));
CREATE TABLE p_dist_s AS p_s ENGINE = Distributed(test_shard_localhost, currentDatabase(), p_s);
SELECT n.null, n FROM merge(currentDatabase(), '^p_(r|dist_s)$') ORDER BY ALL;
SELECT n.null FROM merge(currentDatabase(), '^p_(r|dist_s)$') ORDER BY ALL;

-- A Variant subcolumn next to a column the Distributed child lacks.
CREATE TABLE u_r (id UInt64, a UInt8, b UInt8, v Variant(String, UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE u_s (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
INSERT INTO u_r VALUES (1, 5, 5, 7::UInt8);
INSERT INTO u_s VALUES (10, 'q'), (11, 'r');
CREATE TABLE u_dist_s AS u_s ENGINE = Distributed(test_shard_localhost, currentDatabase(), u_s);
SELECT min(a), min(v.String), count() FROM merge(currentDatabase(), '^u_(r|dist_s)$');

-- https://github.com/ClickHouse/ClickHouse/issues/122524
CREATE TABLE v_a (id UInt64, seed Nullable(String)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE v_b (id UInt64, seed Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO v_a VALUES (1, 'x');
INSERT INTO v_b VALUES (2, 7);
CREATE TABLE v_dist_b AS v_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), v_b);
SELECT id, seed.String FROM merge(currentDatabase(), '^v_(a|dist_b)$') ORDER BY id;

DROP TABLE p_dist_s;
DROP TABLE p_r;
DROP TABLE p_s;
DROP TABLE u_dist_s;
DROP TABLE u_r;
DROP TABLE u_s;
DROP TABLE v_dist_b;
DROP TABLE v_a;
DROP TABLE v_b;
