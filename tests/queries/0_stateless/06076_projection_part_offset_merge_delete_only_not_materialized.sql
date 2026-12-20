-- A projection with `_part_offset` that is added to the table but not materialized in the source parts
-- is built by a merge that only drops rows, and the next such merge merges it.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_proj_not_materialized;

CREATE TABLE t_proj_not_materialized
(
    id UInt64,
    version UInt64,
    v UInt64
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_not_materialized SELECT number, 1, number * 7 FROM numbers(10000);
INSERT INTO t_proj_not_materialized SELECT number, 2, number * 7 + 1 FROM numbers(0, 10000, 3);

ALTER TABLE t_proj_not_materialized ADD PROJECTION p (SELECT id, v, _part_offset ORDER BY v);

OPTIMIZE TABLE t_proj_not_materialized FINAL;

SELECT count() FROM t_proj_not_materialized;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_not_materialized, p);
SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_proj_not_materialized l JOIN mergeTreeProjection(currentDatabase(), t_proj_not_materialized, p) r USING (id);
SELECT id, v FROM t_proj_not_materialized WHERE v = 4201 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

INSERT INTO t_proj_not_materialized SELECT number, 3, number * 7 + 2 FROM numbers(0, 10000, 5);

OPTIMIZE TABLE t_proj_not_materialized FINAL;

SELECT count() FROM t_proj_not_materialized;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_not_materialized, p);
SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_proj_not_materialized l JOIN mergeTreeProjection(currentDatabase(), t_proj_not_materialized, p) r USING (id);
SELECT id, v FROM t_proj_not_materialized WHERE v IN (4201, 4202) SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'projections merged, rebuilt';
SELECT ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_not_materialized' AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj'
ORDER BY event_time_microseconds;

DROP TABLE t_proj_not_materialized;
