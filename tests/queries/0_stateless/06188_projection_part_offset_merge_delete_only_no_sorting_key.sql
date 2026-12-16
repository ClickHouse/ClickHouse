-- a merge that only drops rows merges a projection with _part_offset of a table without a sorting key

DROP TABLE IF EXISTS t_proj_no_key;
DROP TABLE IF EXISTS t_proj_no_key_dynamic;

CREATE TABLE t_proj_no_key (id UInt64, v UInt64, PROJECTION p (SELECT id, v, _part_offset ORDER BY v))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key SELECT number, number * 7 % 100 FROM numbers(1000);
INSERT INTO t_proj_no_key SELECT number + number % 2 * 1000 AS id, id * 7 % 100 FROM numbers(1000);

OPTIMIZE TABLE t_proj_no_key FINAL DEDUPLICATE;

-- the rows of p are the rows of the table
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_proj_no_key UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_proj_no_key, p));
SELECT count() FROM t_proj_no_key WHERE v = 7 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- the merge changes the layout of a dynamic column, so a projection with a key over it is built again
CREATE TABLE t_proj_no_key_dynamic (id UInt64, d Dynamic(max_types = 1), PROJECTION p (SELECT id, d, _part_offset ORDER BY isDynamicElementInSharedData(d)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key_dynamic SELECT number, toUInt64(number)::Dynamic FROM numbers(5);
INSERT INTO t_proj_no_key_dynamic SELECT number, toString(number)::Dynamic FROM numbers(2, 5);

OPTIMIZE TABLE t_proj_no_key_dynamic FINAL DEDUPLICATE BY id;

SELECT (SELECT count() FROM t_proj_no_key_dynamic WHERE isDynamicElementInSharedData(d) = 1 SETTINGS optimize_use_projections = 0)
    = (SELECT count() FROM t_proj_no_key_dynamic WHERE isDynamicElementInSharedData(d) = 1 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1);

SYSTEM FLUSH LOGS part_log;

SELECT table, ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_proj_no_key%' AND event_type = 'MergeParts' AND part_name NOT LIKE '%.proj'
ORDER BY table;

DROP TABLE t_proj_no_key;
DROP TABLE t_proj_no_key_dynamic;
