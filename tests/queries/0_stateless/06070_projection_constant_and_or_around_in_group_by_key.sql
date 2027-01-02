-- A grouping key of an aggregate projection is a constant when `AND` or `OR` around `IN` makes it one, as the stored
-- parts of the projection have always had it: such a key is not stored, and `IN` alone is not a constant.

DROP TABLE IF EXISTS t_projection_and_in;
DROP TABLE IF EXISTS t_projection_or_in;

CREATE TABLE t_projection_and_in
(
    a UInt32, b UInt32, x UInt32,
    PROJECTION p (SELECT a, b, sum(x) GROUP BY 0 AND (1 IN (1, 2)), a, b)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS materialize_projections_on_insert = 1, index_granularity = 1;

CREATE TABLE t_projection_or_in
(
    a UInt32, b UInt32, x UInt32,
    PROJECTION p (SELECT a, b, sum(x) GROUP BY 1 OR a IN (1, 2), a, b)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS materialize_projections_on_insert = 1, index_granularity = 1;

INSERT INTO t_projection_and_in SELECT number % 10, intDiv(number, 10), number + 1 FROM numbers(100);
INSERT INTO t_projection_or_in SELECT number % 10, intDiv(number, 10), number + 1 FROM numbers(100);

SELECT table, groupArray(column) FROM
(
    SELECT table, column FROM system.projection_parts_columns
    WHERE database = currentDatabase() AND table IN ('t_projection_and_in', 't_projection_or_in') AND active
    ORDER BY table, column_position
)
GROUP BY table ORDER BY table;

SELECT a, b, sum(x) FROM t_projection_and_in WHERE a = 5
GROUP BY a, b ORDER BY b, a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

SELECT a, b, sum(x) FROM t_projection_or_in WHERE a = 5
GROUP BY a, b ORDER BY b, a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

DROP TABLE t_projection_and_in;
DROP TABLE t_projection_or_in;
