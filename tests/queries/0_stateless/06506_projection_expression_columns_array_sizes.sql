-- In a Wide part, two projection columns that are expressions shared one stream of array sizes when their names had
-- the same text before the first dot: `arrayDistinct(n.a)` and `arrayDistinct(n.b)`, or two lambdas with `0.5` and `0.9`.
-- Every query is run with the projection and without it.

SET enable_parallel_replicas = 0;

SELECT '-- splitByChar';

CREATE TABLE t_split (host String, ver String,
    PROJECTION p (SELECT splitByChar('.', host), splitByChar('.', ver), count() GROUP BY splitByChar('.', host), splitByChar('.', ver)))
ENGINE = MergeTree ORDER BY host
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_split VALUES ('a.example.com', '1.2'), ('b.org', '10.4.1');
SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() FROM t_split GROUP BY h, v ORDER BY h SETTINGS force_optimize_projection = 1;
SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() FROM t_split GROUP BY h, v ORDER BY h SETTINGS optimize_use_projections = 0;

INSERT INTO t_split VALUES ('b.org', '10.4.1'), ('c', '7.0');
OPTIMIZE TABLE t_split FINAL;
SELECT 'merged', part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_split' AND active;
SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() FROM t_split GROUP BY h, v ORDER BY h SETTINGS force_optimize_projection = 1;
SELECT splitByChar('.', host) AS h, splitByChar('.', ver) AS v, count() FROM t_split GROUP BY h, v ORDER BY h SETTINGS optimize_use_projections = 0;

SELECT '-- arrayFilter';

CREATE TABLE t_filter (k UInt32, v Array(Float64),
    PROJECTION p (SELECT arrayFilter(x -> x > 0.9, v), arrayFilter(x -> x > 0.5, v), count() GROUP BY arrayFilter(x -> x > 0.9, v), arrayFilter(x -> x > 0.5, v)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_filter VALUES (1, [0.1, 0.6, 0.95]), (2, [0.7, 0.8]);
SELECT arrayFilter(x -> x > 0.5, v) AS a, count() FROM t_filter GROUP BY a ORDER BY a SETTINGS force_optimize_projection = 1;
SELECT arrayFilter(x -> x > 0.5, v) AS a, count() FROM t_filter GROUP BY a ORDER BY a SETTINGS optimize_use_projections = 0;

SELECT '-- arrayFilter, the other order';

CREATE TABLE t_filter_2 (k UInt32, v Array(Float64),
    PROJECTION p (SELECT arrayFilter(x -> x > 0.5, v), arrayFilter(x -> x > 0.9, v), count() GROUP BY arrayFilter(x -> x > 0.5, v), arrayFilter(x -> x > 0.9, v)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_filter_2 VALUES (1, [0.1, 0.6, 0.95]), (2, [0.7, 0.8]);
INSERT INTO t_filter_2 VALUES (3, [0.95, 0.99, 0.6]), (4, [0.7, 0.8]);
OPTIMIZE TABLE t_filter_2 FINAL;
SELECT arrayFilter(x -> x > 0.5, v) AS a, arrayFilter(x -> x > 0.9, v) AS b, count() FROM t_filter_2 GROUP BY a, b ORDER BY a SETTINGS force_optimize_projection = 1;
SELECT arrayFilter(x -> x > 0.5, v) AS a, arrayFilter(x -> x > 0.9, v) AS b, count() FROM t_filter_2 GROUP BY a, b ORDER BY a SETTINGS optimize_use_projections = 0;

SELECT '-- arrayDistinct, Compact parts merged into a Wide one';

CREATE TABLE t_distinct (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64),
    PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), count() GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_distinct VALUES (1, [1, 1], [1, 2]), (2, [3, 4], [5, 5]);
INSERT INTO t_distinct VALUES (3, [6, 7, 8], [9, 9, 9]);
SELECT arrayDistinct(`n.a`) AS a, arrayDistinct(`n.b`) AS b, count() FROM t_distinct GROUP BY a, b ORDER BY a SETTINGS force_optimize_projection = 1;
ALTER TABLE t_distinct MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
OPTIMIZE TABLE t_distinct FINAL;
SELECT 'merged', part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_distinct' AND active;
SELECT arrayDistinct(`n.a`) AS a, arrayDistinct(`n.b`) AS b, count() FROM t_distinct GROUP BY a, b ORDER BY a SETTINGS force_optimize_projection = 1;
SELECT arrayDistinct(`n.a`) AS a, arrayDistinct(`n.b`) AS b, count() FROM t_distinct GROUP BY a, b ORDER BY a SETTINGS optimize_use_projections = 0;

SELECT '-- mapFilter';

CREATE TABLE t_map (k UInt32, m Map(String, Float64),
    PROJECTION p (SELECT mapFilter((k, v) -> v > 0.5, m), mapFilter((k, v) -> v > 0.9, m), count() GROUP BY mapFilter((k, v) -> v > 0.5, m), mapFilter((k, v) -> v > 0.9, m)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_map VALUES (1, {'a': 0.6, 'b': 0.95}), (2, {'c': 0.7});
SELECT mapFilter((k, v) -> v > 0.5, m) AS a, mapFilter((k, v) -> v > 0.9, m) AS b, count() FROM t_map GROUP BY a, b ORDER BY toString(a) SETTINGS force_optimize_projection = 1;
SELECT mapFilter((k, v) -> v > 0.5, m) AS a, mapFilter((k, v) -> v > 0.9, m) AS b, count() FROM t_map GROUP BY a, b ORDER BY toString(a) SETTINGS optimize_use_projections = 0;

SELECT '-- a normal projection with WHERE';

CREATE TABLE t_normal (k UInt32, v Array(Float64),
    PROJECTION p (SELECT k, arrayFilter(x -> x > 0.5, v), arrayFilter(x -> x > 0.9, v) WHERE k > 0 ORDER BY k))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_normal VALUES (1, [0.1, 0.6, 0.95]), (2, [0.7, 0.8]);
SELECT * FROM mergeTreeProjection(currentDatabase(), t_normal, p) ORDER BY k;
SELECT k, arrayFilter(x -> x > 0.5, v), arrayFilter(x -> x > 0.9, v) FROM t_normal ORDER BY k;

SELECT '-- the columns of a Nested still share array sizes: a column added later takes them';

CREATE TABLE t_members (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64),
    PROJECTION p (SELECT * ORDER BY `n.b`))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_members VALUES (1, [1, 1], [1, 2]), (2, [3], [5]);
ALTER TABLE t_members ADD COLUMN `n.c` Array(UInt64);
SELECT k, `n.a`, `n.b`, `n.c` FROM t_members WHERE `n.b` = [1, 2] SETTINGS force_optimize_projection = 1;
SELECT `n.c` FROM mergeTreeProjection(currentDatabase(), t_members, p) ORDER BY `n.c`;

DROP TABLE t_split, t_filter, t_filter_2, t_distinct, t_map, t_normal, t_members;
