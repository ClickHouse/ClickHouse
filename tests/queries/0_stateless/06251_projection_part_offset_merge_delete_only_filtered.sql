-- a merge that only drops rows merges a filtered projection with _part_offset if it reads stored columns only

DROP TABLE IF EXISTS t_filtered_proj;
DROP TABLE IF EXISTS t_filtered_proj_dynamic;

CREATE TABLE t_filtered_proj
(
    id UInt64,
    v UInt64,
    PROJECTION p (SELECT id, v, _part_offset WHERE v % 3 = 0 ORDER BY v),
    PROJECTION p_offset (SELECT id, _part_offset WHERE _part_offset % 3 = 0 ORDER BY id),
    PROJECTION p_alias (SELECT id, _part_offset AS v WHERE v % 3 = 0 ORDER BY id)
)
ENGINE = MergeTree ORDER BY id
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_filtered_proj SELECT number, number * 7 FROM numbers(1000);
INSERT INTO t_filtered_proj SELECT number + number % 2 * 1000 AS id, id * 7 FROM numbers(1000);

OPTIMIZE TABLE t_filtered_proj FINAL DEDUPLICATE;

-- the rows of each projection are the rows of the table that pass its filter
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_filtered_proj WHERE v % 3 = 0 UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_filtered_proj, p));
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_filtered_proj WHERE _part_offset % 3 = 0 UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_filtered_proj, p_offset));
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_filtered_proj WHERE _part_offset % 3 = 0 UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_filtered_proj, p_alias));

-- a filter over the layout of a dynamic column changes in a merge: the projection is rebuilt
CREATE TABLE t_filtered_proj_dynamic
(
    id UInt64,
    d Dynamic(max_types = 1),
    PROJECTION p (SELECT id, _part_offset WHERE isDynamicElementInSharedData(d) ORDER BY id),
    PROJECTION p_matcher (SELECT id, _part_offset WHERE isDynamicElementInSharedData(COLUMNS('^d$')) ORDER BY id)
)
ENGINE = MergeTree ORDER BY id
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_filtered_proj_dynamic SELECT number, toUInt64(number)::Dynamic FROM numbers(5);
INSERT INTO t_filtered_proj_dynamic SELECT number, toString(number)::Dynamic FROM numbers(2, 5);

OPTIMIZE TABLE t_filtered_proj_dynamic FINAL DEDUPLICATE BY id;

SELECT (SELECT arraySort(groupArray((id, _part_offset))) FROM t_filtered_proj_dynamic WHERE isDynamicElementInSharedData(d))
    = (SELECT arraySort(groupArray((id, _parent_part_offset))) FROM mergeTreeProjection(currentDatabase(), t_filtered_proj_dynamic, p));
SELECT (SELECT arraySort(groupArray((id, _part_offset))) FROM t_filtered_proj_dynamic WHERE isDynamicElementInSharedData(d))
    = (SELECT arraySort(groupArray((id, _parent_part_offset))) FROM mergeTreeProjection(currentDatabase(), t_filtered_proj_dynamic, p_matcher));

SYSTEM FLUSH LOGS part_log;

-- p is merged, the projections that filter by the offset or by the layout are rebuilt
SELECT table, ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_filtered_proj%' AND event_type = 'MergeParts' AND part_name NOT LIKE '%.proj'
ORDER BY table;

DROP TABLE t_filtered_proj;
DROP TABLE t_filtered_proj_dynamic;
