-- A grouping key of an aggregate projection with `IN` over a list of values is stored as a column, even when it is a constant,
-- so that the parts of the projection keep the layout that the existing parts have.

DROP TABLE IF EXISTS t_projection_in_key;

CREATE TABLE t_projection_in_key
(
    a UInt32, b UInt32, x UInt32,
    PROJECTION p (SELECT a, b, sum(x) GROUP BY 1 IN (1, 2), a, b)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS materialize_projections_on_insert = 1, index_granularity = 1;

INSERT INTO t_projection_in_key SELECT number % 10, intDiv(number, 10), number + 1 FROM numbers(100);

SELECT column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_in_key' AND active
ORDER BY column_position;

SELECT `in(1, (1, 2))`, count() FROM mergeTreeProjection(currentDatabase(), t_projection_in_key, p) GROUP BY 1;

SELECT a, b, sum(x) FROM t_projection_in_key WHERE a = 5
GROUP BY a, b ORDER BY b, a
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p';

DROP TABLE t_projection_in_key;
