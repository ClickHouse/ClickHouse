-- a merge that only drops rows merges a projection with _part_offset of a table without a sorting key

DROP TABLE IF EXISTS t_proj_no_key;
DROP TABLE IF EXISTS t_proj_no_key_dynamic;
DROP TABLE IF EXISTS t_proj_no_key_type;
DROP TABLE IF EXISTS t_proj_no_key_type_late;

CREATE TABLE t_proj_no_key (id UInt64, v UInt64, PROJECTION p (SELECT id, v, _part_offset ORDER BY v))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key SELECT number, number * 7 % 100 FROM numbers(1000);
INSERT INTO t_proj_no_key SELECT number + number % 2 * 1000 AS id, id * 7 % 100 FROM numbers(1000);

OPTIMIZE TABLE t_proj_no_key FINAL DEDUPLICATE;

-- the rows of p are the rows of the table
SELECT count(), uniqExact(id, offset) FROM (SELECT id, _part_offset AS offset FROM t_proj_no_key UNION ALL SELECT id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_proj_no_key, p));
SELECT count() FROM t_proj_no_key WHERE v = 7 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a key over the layout of a dynamic column changes in a merge: the projection is rebuilt
CREATE TABLE t_proj_no_key_dynamic (id UInt64, d Dynamic(max_types = 1), PROJECTION p (SELECT id, d, _part_offset ORDER BY isDynamicElementInSharedData(d)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key_dynamic SELECT number, toUInt64(number)::Dynamic FROM numbers(5);
INSERT INTO t_proj_no_key_dynamic SELECT number, toString(number)::Dynamic FROM numbers(2, 5);

OPTIMIZE TABLE t_proj_no_key_dynamic FINAL DEDUPLICATE BY id;

SELECT (SELECT count() FROM t_proj_no_key_dynamic WHERE isDynamicElementInSharedData(d) = 1 SETTINGS optimize_use_projections = 0)
    = (SELECT count() FROM t_proj_no_key_dynamic WHERE isDynamicElementInSharedData(d) = 1 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1);

-- a column of the key changed its type without a rewrite of the parts: the projection is rebuilt
CREATE TABLE t_proj_no_key_type (id UInt64, e Enum8('b' = 1, 'a' = 2), PROJECTION p (SELECT e, _part_offset ORDER BY toString(e)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key_type SELECT number, if(number % 2, 'a', 'b') FROM numbers(10);
INSERT INTO t_proj_no_key_type SELECT number + 5, if(number % 2, 'a', 'b') FROM numbers(10);
ALTER TABLE t_proj_no_key_type MODIFY COLUMN e Int8;

OPTIMIZE TABLE t_proj_no_key_type FINAL DEDUPLICATE;

SELECT (SELECT count() FROM t_proj_no_key_type WHERE toString(e) = '2' SETTINGS optimize_use_projections = 0)
    = (SELECT count() FROM t_proj_no_key_type WHERE toString(e) = '2' SETTINGS optimize_use_projections = 1, force_optimize_projection = 1);

-- the same for a column that only the projection parts store, in a key that reads only its type
CREATE TABLE t_proj_no_key_type_late (id Int64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_proj_no_key_type_late SELECT number FROM numbers(10);
INSERT INTO t_proj_no_key_type_late SELECT number + 5 FROM numbers(10);
ALTER TABLE t_proj_no_key_type_late ADD COLUMN e Enum8('b' = 1, 'a' = 2) DEFAULT 'b', ADD PROJECTION p (SELECT id, _part_offset ORDER BY id * if(toTypeName(e) = 'Int8', -1, 1));
ALTER TABLE t_proj_no_key_type_late MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_proj_no_key_type_late MODIFY COLUMN e Int8 DEFAULT 1;

OPTIMIZE TABLE t_proj_no_key_type_late FINAL DEDUPLICATE;

SELECT (SELECT count() FROM t_proj_no_key_type_late WHERE id * if(toTypeName(e) = 'Int8', -1, 1) = -7 SETTINGS optimize_use_projections = 0)
    = (SELECT count() FROM t_proj_no_key_type_late WHERE id * if(toTypeName(e) = 'Int8', -1, 1) = -7 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1);

SYSTEM FLUSH LOGS part_log;

SELECT table, ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections'] FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_proj_no_key%' AND event_type = 'MergeParts' AND part_name NOT LIKE '%.proj'
ORDER BY table;

DROP TABLE t_proj_no_key;
DROP TABLE t_proj_no_key_dynamic;
DROP TABLE t_proj_no_key_type;
DROP TABLE t_proj_no_key_type_late;
