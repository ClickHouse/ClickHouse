-- Tags: no-random-detach
-- Tag no-random-detach: outdated parts are loaded asynchronously after `ATTACH`, so they may be missing from `system.projection_parts`

-- `_state` in `system.projection_parts_columns` follows the parent part, as `active` and `system.projection_parts` do.

DROP TABLE IF EXISTS t_proj_cols_state;

CREATE TABLE t_proj_cols_state (k UInt64, v String, PROJECTION p (SELECT v, k ORDER BY v)) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 100500;
SYSTEM STOP MERGES t_proj_cols_state;
INSERT INTO t_proj_cols_state VALUES (1, 'a');
INSERT INTO t_proj_cols_state VALUES (2, 'b');
SYSTEM START MERGES t_proj_cols_state;
OPTIMIZE TABLE t_proj_cols_state FINAL;

SELECT 'projection_parts', active, _state FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_proj_cols_state' GROUP BY active, _state ORDER BY active, _state;
SELECT 'projection_parts_columns', active, _state FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_cols_state' GROUP BY active, _state ORDER BY active, _state;

DROP TABLE t_proj_cols_state;
