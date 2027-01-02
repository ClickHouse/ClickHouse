-- An `INSERT` or an unrelated `ALTER` must use the same grouping keys as the stored projection.
DROP TABLE IF EXISTS t_tuple_alias;
DROP TABLE IF EXISTS t_tuple_position;

SET async_insert = 0;

CREATE TABLE t_tuple_alias
(
    a UInt8, b UInt8, c UInt8,
    PROJECTION p (SELECT ((a, b), c) AS k, count() GROUP BY k)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_tuple_alias SETTINGS group_by_unwrap_nested_tuples = 0
VALUES (1, 2, 3), (1, 2, 3), (4, 5, 3), (1, 2, 6);
ALTER TABLE t_tuple_alias ADD COLUMN d UInt8 SETTINGS group_by_unwrap_nested_tuples = 0;

-- Merge the stored counts by all physical keys, whether the inner tuple is one column or two.
SELECT c, countMerge(`count()`) AS n
FROM mergeTreeProjection(currentDatabase(), 't_tuple_alias', 'p')
GROUP BY * EXCEPT (`count()`) ORDER BY c, n;

-- Reverse the settings and resolve the nested tuple by position when adding the projection.
CREATE TABLE t_tuple_position (a UInt8, b UInt8, c UInt8)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

SET enable_positional_arguments_for_projections = 1;
ALTER TABLE t_tuple_position ADD PROJECTION p (SELECT ((a, b), c) AS k, count() GROUP BY 1)
SETTINGS group_by_unwrap_nested_tuples = 0;
INSERT INTO t_tuple_position SETTINGS group_by_unwrap_nested_tuples = 1 VALUES (7, 8, 9), (7, 8, 9);

SELECT c, countMerge(`count()`) AS n
FROM mergeTreeProjection(currentDatabase(), 't_tuple_position', 'p')
GROUP BY * EXCEPT (`count()`) ORDER BY c, n;

DROP TABLE t_tuple_alias;
DROP TABLE t_tuple_position;
