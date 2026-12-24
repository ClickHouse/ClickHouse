-- Index analysis over a `mortonEncode` range that spans the whole 64-bit curve must not overflow.

DROP TABLE IF EXISTS t_morton_full_range;
DROP TABLE IF EXISTS t_morton_full_range_minmax;

CREATE TABLE t_morton_full_range (x UInt32, y UInt32)
ENGINE = MergeTree ORDER BY mortonEncode(x, y)
SETTINGS index_granularity = 1;

INSERT INTO t_morton_full_range VALUES (0, 0), (4294967295, 0), (0, 4294967295), (4294967295, 4294967295);

SELECT hex(min(mortonEncode(x, y))), hex(max(mortonEncode(x, y))) FROM t_morton_full_range;
SELECT count() FROM t_morton_full_range WHERE x < 10 AND y < 10;
SELECT count() FROM t_morton_full_range WHERE x > 4294967285 AND y < 10;
SELECT count() FROM t_morton_full_range WHERE x > 4294967285 AND y > 4294967285;
SELECT count() FROM t_morton_full_range WHERE x >= 0 AND y >= 0;

CREATE TABLE t_morton_full_range_minmax (x UInt32, y UInt32, INDEX i mortonEncode(x, y) TYPE minmax GRANULARITY 4)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1;

INSERT INTO t_morton_full_range_minmax VALUES (0, 0), (4294967295, 0), (0, 4294967295), (4294967295, 4294967295);

SELECT count() FROM t_morton_full_range_minmax WHERE x < 10 AND y < 10;
SELECT count() FROM t_morton_full_range_minmax WHERE x > 4294967285 AND y < 10;
SELECT count() FROM t_morton_full_range_minmax WHERE x > 4294967285 AND y > 4294967285;

DROP TABLE t_morton_full_range;
DROP TABLE t_morton_full_range_minmax;
