-- a merge that only drops rows merges a projection with _part_offset of a table without a sorting key

SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS t_proj_no_key;
DROP TABLE IF EXISTS t_proj_no_key_changed_type;

CREATE TABLE t_proj_no_key
(
    id UInt64,
    v UInt64,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key SELECT number, number * 7 FROM numbers(10000);
INSERT INTO t_proj_no_key SELECT number, number * 7 FROM numbers(10000, 10000);

DELETE FROM t_proj_no_key WHERE id % 4 = 0;
OPTIMIZE TABLE t_proj_no_key FINAL;

SELECT 'no sorting key';
SELECT count() FROM t_proj_no_key;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_no_key, p);
SELECT count() FROM (SELECT id, v, _part_offset FROM t_proj_no_key EXCEPT SELECT id, v, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_proj_no_key, p));
SELECT id FROM t_proj_no_key WHERE v = 7 * 14999 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- the parts store the time with the old time zone, so the order of the projection parts is not the one of its sorting key now
CREATE TABLE t_proj_no_key_changed_type
(
    id UInt64,
    ts DateTime('UTC'),
    PROJECTION p (SELECT id, ts, _part_offset ORDER BY toHour(ts))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key_changed_type SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
INSERT INTO t_proj_no_key_changed_type SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(24);
ALTER TABLE t_proj_no_key_changed_type MODIFY COLUMN ts DateTime('Asia/Tokyo');

OPTIMIZE TABLE t_proj_no_key_changed_type FINAL DEDUPLICATE;

SELECT 'sorting key on a column with a changed type';
SELECT count() FROM t_proj_no_key_changed_type WHERE toHour(ts) = 0 SETTINGS optimize_use_projections = 0;
SELECT count() FROM t_proj_no_key_changed_type WHERE toHour(ts) = 0 SETTINGS optimize_use_projections = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'merged, rebuilt';
SELECT table, ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_proj_no_key%' AND event_type = 'MergeParts' AND error = 0
    AND part_name NOT LIKE '%.proj' AND length(merged_from) > 1
ORDER BY table, event_time_microseconds DESC LIMIT 1 BY table;

DROP TABLE t_proj_no_key;
DROP TABLE t_proj_no_key_changed_type;
