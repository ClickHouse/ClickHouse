-- The sizes of an array or a map are stored in a file named by the column up to the first dot. A projection stores an expression in a column named
-- by its text, so two expressions such as `arrayDistinct(n.a)` and `arrayDistinct(n.b)` would share this file. Such a projection is refused.

SET enable_parallel_replicas = 0, optimize_use_projections = 1;

CREATE TABLE t_split (host String, ver String,
    PROJECTION p (SELECT splitByChar('.', host), splitByChar('.', ver), count() GROUP BY splitByChar('.', host), splitByChar('.', ver)))
ENGINE = MergeTree ORDER BY host SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_map (k UInt32, m Map(String, Float64),
    PROJECTION p (SELECT mapFilter((k, v) -> v > 0.5, m), mapFilter((k, v) -> v > 0.9, m), count() GROUP BY mapFilter((k, v) -> v > 0.5, m), mapFilter((k, v) -> v > 0.9, m)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic'; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_normal (k UInt32, v Array(Float64),
    PROJECTION p (SELECT k, arrayFilter(x -> x > 0.5, v), arrayFilter(x -> x > 0.9, v) WHERE k > 0 ORDER BY k))
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }

-- The table has columns with the names of the expressions. The second projection also reads them.
CREATE TABLE t_same_names (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `arrayDistinct(n.a)` Array(UInt64), `arrayDistinct(n.b)` Array(UInt64),
    PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), count() GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`)))
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_same_names (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `arrayDistinct(n.a)` Array(UInt64), `arrayDistinct(n.b)` Array(UInt64),
    PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), max(length(`arrayDistinct(n.a)`) + length(`arrayDistinct(n.b)`))
        GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`)))
ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1; -- { serverError BAD_ARGUMENTS }

SELECT 'arrays of a Nested';

CREATE TABLE t_nested (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64), `n.c` Array(UInt64) ALIAS arrayDistinct(`n.b`),
    PROJECTION p_keys (SELECT `n.a`, `n.b`, count() GROUP BY `n.a`, `n.b`),
    PROJECTION p_order (SELECT * ORDER BY `n.b`),
    PROJECTION p_where (SELECT k, `n.a`, `n.b`, `n.c` WHERE k > 0 ORDER BY k))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

ALTER TABLE t_nested ADD PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), count() GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`)); -- { serverError BAD_ARGUMENTS }

INSERT INTO t_nested VALUES (1, [1, 1], [2, 2]), (2, [3], [4]);
INSERT INTO t_nested VALUES (3, [3], [4]), (4, [5, 6, 7], [8, 9, 10]);
OPTIMIZE TABLE t_nested FINAL;

SELECT name, part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_nested' AND active ORDER BY name;
SELECT `n.a`, `n.b`, count() FROM t_nested GROUP BY `n.a`, `n.b` ORDER BY `n.a` SETTINGS force_optimize_projection_name = 'p_keys';
SELECT * FROM mergeTreeProjection(currentDatabase(), t_nested, p_order) ORDER BY k;
SELECT * FROM mergeTreeProjection(currentDatabase(), t_nested, p_where) ORDER BY k;

SELECT 'share_nested_offsets = 0';

CREATE TABLE t_not_shared (k UInt32, `n.a` Array(UInt64), `n.b` Array(UInt64),
    PROJECTION p (SELECT arrayDistinct(`n.a`), arrayDistinct(`n.b`), count() GROUP BY arrayDistinct(`n.a`), arrayDistinct(`n.b`)))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_not_shared VALUES (1, [1, 1], [1, 2]), (2, [3, 4], [5, 5]);
SELECT arrayDistinct(`n.a`) AS a, arrayDistinct(`n.b`) AS b, count() FROM t_not_shared GROUP BY a, b ORDER BY a SETTINGS force_optimize_projection = 1;

DROP TABLE t_nested, t_not_shared;
