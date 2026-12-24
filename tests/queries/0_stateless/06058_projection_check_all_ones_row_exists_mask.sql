-- A lightweight `DELETE` that matches no row, applied in one batch with another mutation, leaves a `_row_exists` mask with no zero.
-- The projection then has as many rows as the part, and it is correct: it must not be reported broken.

DROP TABLE IF EXISTS t_proj_mask;
CREATE TABLE t_proj_mask (k UInt64, v UInt64, s String, PROJECTION p (SELECT * ORDER BY v))
ENGINE = MergeTree ORDER BY k SETTINGS lightweight_mutation_projection_mode = 'rebuild', index_granularity = 8;
INSERT INTO t_proj_mask SELECT number, number % 10, 'a' FROM numbers(1000);

-- Hold the mutations so that both are applied to the part in one batch.
SYSTEM STOP MERGES t_proj_mask;
DELETE FROM t_proj_mask WHERE k = 100000 SETTINGS lightweight_deletes_sync = 0;
ALTER TABLE t_proj_mask UPDATE s = 'b' WHERE 1 SETTINGS mutations_sync = 0;
SYSTEM START MERGES t_proj_mask;
-- Mutations are applied in order, so waiting for this one waits for the two above.
ALTER TABLE t_proj_mask UPDATE s = 'c' WHERE 0 SETTINGS mutations_sync = 2;

SELECT rows, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 't_proj_mask' AND active;
SELECT countIf(_row_exists = 0), count() FROM t_proj_mask SETTINGS apply_deleted_mask = 0;
SELECT name, rows, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_proj_mask' AND active;
CHECK TABLE t_proj_mask SETTINGS check_query_single_value_result = 1;

DETACH TABLE t_proj_mask;
ATTACH TABLE t_proj_mask;
SELECT is_broken, exception FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_proj_mask' AND active;
SELECT count() FROM t_proj_mask WHERE v = 3 SETTINGS force_optimize_projection_name = 'p';

DROP TABLE t_proj_mask;
