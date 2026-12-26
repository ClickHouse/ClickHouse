-- `MATERIALIZE PROJECTION` builds a projection part again when the part lacks a column that the projection has now

DROP TABLE IF EXISTS t_stale_projection;

CREATE TABLE t_stale_projection
(
    a UInt64,
    b UInt64,
    d UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p_normal (SELECT a, c ORDER BY a),
    PROJECTION p_aggregate (SELECT a, sum(c) GROUP BY a)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_stale_projection (a, b, d) VALUES (1, 100, 500), (2, 200, 600);

-- the projection parts have `b`, and after this change the projections read `d`
ALTER TABLE t_stale_projection MODIFY COLUMN c UInt64 ALIAS d + 1;

SELECT 'before', name, groupArray(column)
FROM (SELECT name, column FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_stale_projection' AND active ORDER BY name, column_position)
GROUP BY name ORDER BY name;

ALTER TABLE t_stale_projection MATERIALIZE PROJECTION p_normal SETTINGS mutations_sync = 2;
ALTER TABLE t_stale_projection MATERIALIZE PROJECTION p_aggregate SETTINGS mutations_sync = 2;

SELECT 'after', name, groupArray(column)
FROM (SELECT name, column FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_stale_projection' AND active ORDER BY name, column_position)
GROUP BY name ORDER BY name;

SELECT a, c FROM t_stale_projection WHERE a = 2 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT a, sum(c) FROM t_stale_projection GROUP BY a ORDER BY a SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_stale_projection;
