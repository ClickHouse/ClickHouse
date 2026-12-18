DROP TABLE IF EXISTS t_virtual_projection;
CREATE TABLE t_virtual_projection
(
    id UInt64,
    PROJECTION p (SELECT _partition_id, count() GROUP BY _partition_id),
    PROJECTION p_count (SELECT count())
)
ENGINE = MergeTree PARTITION BY id % 2 ORDER BY id
SETTINGS materialize_projections_on_insert = 1;

-- A reader-only column is absent on insert. Do not commit an empty projection alongside nonempty data.
INSERT INTO t_virtual_projection VALUES (1), (2), (3); -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT count() FROM t_virtual_projection SETTINGS optimize_use_projections = 0;

-- A projection that only counts rows still has to see the whole input.
ALTER TABLE t_virtual_projection DROP PROJECTION p;
INSERT INTO t_virtual_projection VALUES (1), (2), (3);
SELECT count() FROM t_virtual_projection
    SETTINGS optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0,
             optimize_use_projections = 1, force_optimize_projection = 1;
SELECT count() FROM t_virtual_projection SETTINGS optimize_use_projections = 0;

DROP TABLE t_virtual_projection;
