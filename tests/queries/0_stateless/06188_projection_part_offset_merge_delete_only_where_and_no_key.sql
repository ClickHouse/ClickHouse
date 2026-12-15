-- a merge that only drops rows merges a projection with a filter on stored columns, and a projection of a table without a sorting key

SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS t_proj_filter_stored;
DROP TABLE IF EXISTS t_proj_no_key;
DROP TABLE IF EXISTS t_proj_filter_rebuilt;
DROP TABLE IF EXISTS t_proj_unstored_column;
DROP TABLE IF EXISTS t_proj_changed_type;
DROP TABLE IF EXISTS t_proj_no_key_changed_type;

CREATE TABLE t_proj_filter_stored
(
    id UInt64,
    version UInt64,
    v UInt64,
    PROJECTION p (SELECT id, v, _part_offset WHERE id % 2 = 0 ORDER BY v)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_filter_stored SELECT number, 1, number * 7 FROM numbers(10000);
INSERT INTO t_proj_filter_stored SELECT number, 2, number * 7 + 1 FROM numbers(0, 10000, 3);

OPTIMIZE TABLE t_proj_filter_stored FINAL;

SELECT 'filter on a stored column';
SELECT count() FROM t_proj_filter_stored WHERE id % 2 = 0 SETTINGS optimize_use_projections = 0;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_stored, p);
SELECT count() FROM (SELECT id, v, _part_offset FROM t_proj_filter_stored WHERE id % 2 = 0 EXCEPT SELECT id, v, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_proj_filter_stored, p));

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

-- these read more than stored columns, so the merge still builds them again
CREATE TABLE t_proj_filter_rebuilt
(
    id UInt64,
    version UInt64,
    a UInt64 ALIAS id % 2,
    t Tuple(x UInt64) ALIAS tuple(id % 2),
    d Dynamic,
    PROJECTION p_alias (SELECT id, _part_offset WHERE a = 0 ORDER BY id),
    PROJECTION p_alias_subcolumn (SELECT id, _part_offset WHERE t.x = 0 ORDER BY id),
    PROJECTION p_offset (SELECT id, _part_offset, _part_offset + 1 AS next WHERE id >= 0 ORDER BY id),
    PROJECTION p_row_number (SELECT id, _part_offset WHERE rowNumberInBlock() >= 0 ORDER BY id),
    PROJECTION p_with (WITH rowNumberInBlock() AS version SELECT id, _part_offset WHERE version >= 0 ORDER BY id),
    PROJECTION p_select_alias (SELECT _part_offset AS version, id WHERE version >= 0 ORDER BY id),
    PROJECTION p_dynamic (SELECT id, _part_offset WHERE d IS NULL ORDER BY id)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_filter_rebuilt (id, version) SELECT number, 1 FROM numbers(10000);
INSERT INTO t_proj_filter_rebuilt (id, version) SELECT number, 2 FROM numbers(0, 10000, 3);

OPTIMIZE TABLE t_proj_filter_rebuilt FINAL;

SELECT 'filters that are built again';
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_alias);
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_alias_subcolumn);
SELECT count(), countIf(`plus(_part_offset, 1)` != _parent_part_offset + 1) FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_offset);
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_row_number);
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_with);
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_select_alias);
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_filter_rebuilt, p_dynamic);

-- the parts do not store a, so its value there is computed on read
CREATE TABLE t_proj_unstored_column
(
    id UInt64,
    version UInt64,
    a UInt64 ALIAS id % 2,
    PROJECTION p (SELECT id, a, _part_offset WHERE a = 0 ORDER BY id)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_unstored_column SELECT number, 1 FROM numbers(1000);
INSERT INTO t_proj_unstored_column SELECT number, 2 FROM numbers(0, 1000, 3);
ALTER TABLE t_proj_unstored_column MODIFY COLUMN a UInt64 DEFAULT id % 3;

OPTIMIZE TABLE t_proj_unstored_column FINAL;

SELECT 'filter on a column that the parts do not store';
SELECT count() FROM t_proj_unstored_column WHERE a = 0 SETTINGS optimize_use_projections = 0;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_proj_unstored_column, p);

-- the parts store the time with the old time zone, and the new one moves the hours
CREATE TABLE t_proj_changed_type
(
    id UInt64,
    version UInt64,
    ts DateTime('UTC'),
    PROJECTION p (SELECT id, ts, _part_offset WHERE toHour(ts) = 0 ORDER BY id)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_changed_type SELECT number, 1, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(1000);
INSERT INTO t_proj_changed_type SELECT number, 2, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(0, 1000, 3);
ALTER TABLE t_proj_changed_type MODIFY COLUMN ts DateTime('Asia/Tokyo');

OPTIMIZE TABLE t_proj_changed_type FINAL;

SELECT 'filter on a column with a changed type';
SELECT count() FROM t_proj_changed_type WHERE toHour(ts) = 0 SETTINGS optimize_use_projections = 0;
SELECT count() FROM (SELECT id FROM t_proj_changed_type WHERE toHour(ts) = 0 EXCEPT SELECT id FROM mergeTreeProjection(currentDatabase(), t_proj_changed_type, p));

-- the same for the sorting key of a projection of a table without a sorting key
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
WHERE database = currentDatabase() AND table LIKE 't_proj_%' AND event_type = 'MergeParts' AND error = 0
    AND part_name NOT LIKE '%.proj' AND length(merged_from) > 1
ORDER BY table, event_time_microseconds DESC LIMIT 1 BY table;

DROP TABLE t_proj_filter_stored;
DROP TABLE t_proj_no_key;
DROP TABLE t_proj_filter_rebuilt;
DROP TABLE t_proj_unstored_column;
DROP TABLE t_proj_changed_type;
DROP TABLE t_proj_no_key_changed_type;
