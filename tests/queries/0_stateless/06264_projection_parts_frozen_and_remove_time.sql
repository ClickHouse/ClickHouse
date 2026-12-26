-- Tags: no-random-detach
-- no-random-detach: `is_frozen` is set in memory by `FREEZE` and is not restored when the table is attached again.
-- `system.projection_parts` reports `is_frozen` and `remove_time` of the parent part, as `system.parts` does,
-- and `system.projection_parts_columns` reports its `remove_time`, as `system.parts_columns` does.

DROP TABLE IF EXISTS t_proj_parent_fields;

CREATE TABLE t_proj_parent_fields (k UInt64, v String, PROJECTION p (SELECT v, k ORDER BY v))
ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 100500;

SYSTEM STOP MERGES t_proj_parent_fields;
INSERT INTO t_proj_parent_fields VALUES (1, 'a');
INSERT INTO t_proj_parent_fields VALUES (2, 'b');
ALTER TABLE t_proj_parent_fields FREEZE;
SYSTEM START MERGES t_proj_parent_fields;
OPTIMIZE TABLE t_proj_parent_fields FINAL;

SELECT 'parts', active, is_frozen, remove_time > 0, count()
FROM system.parts WHERE database = currentDatabase() AND table = 't_proj_parent_fields'
GROUP BY ALL ORDER BY ALL;

SELECT 'projection_parts', active, is_frozen, remove_time > 0, count()
FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_proj_parent_fields'
GROUP BY ALL ORDER BY ALL;

SELECT 'parts_columns', active, remove_time > 0, count()
FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_proj_parent_fields' AND column IN ('k', 'v')
GROUP BY ALL ORDER BY ALL;

SELECT 'projection_parts_columns', active, remove_time > 0, count()
FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_parent_fields'
GROUP BY ALL ORDER BY ALL;

DROP TABLE t_proj_parent_fields;
