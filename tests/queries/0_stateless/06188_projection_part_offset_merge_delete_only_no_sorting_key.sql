-- a merge that only drops rows merges a projection with _part_offset of a table without a sorting key

DROP TABLE IF EXISTS t_proj_no_key;

CREATE TABLE t_proj_no_key
(
    id UInt64,
    ts DateTime('UTC'),
    PROJECTION p (SELECT id, _part_offset ORDER BY id),
    PROJECTION p_changed_key (SELECT ts, _part_offset ORDER BY toHour(ts))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key SELECT number, number * 3600 FROM numbers(24);
INSERT INTO t_proj_no_key SELECT number + number % 2 * 100 AS id, id * 3600 FROM numbers(24);

-- the parts keep the old time zone, so the sorting key of p_changed_key has other values now
ALTER TABLE t_proj_no_key MODIFY COLUMN ts DateTime('Asia/Tokyo');

OPTIMIZE TABLE t_proj_no_key FINAL DEDUPLICATE;

-- the rows of p are the rows of the table
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_proj_no_key UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_proj_no_key, p));
SELECT count() FROM t_proj_no_key WHERE toHour(ts) = 0 SETTINGS optimize_use_projections = 1;

SYSTEM FLUSH LOGS part_log;

-- p is merged, p_changed_key is rebuilt
SELECT ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table = 't_proj_no_key' AND event_type = 'MergeParts' AND part_name NOT LIKE '%.proj';

DROP TABLE t_proj_no_key;
