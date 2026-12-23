-- A table without a sorting key with a text index and a projection with `_part_offset`.
-- The merged rows are a concatenation of the source parts, so there is no offset mapping to filter projection rows by:
-- a merge that drops rows merges the text index, but rebuilds the projection.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET enable_analyzer = 1;
SET lightweight_deletes_sync = 2;
-- Queries with `force_data_skipping_indices` must not be analyzed for reading from the projections.
SET optimize_use_projections = 0;

DROP TABLE IF EXISTS t_no_sorting_key;

CREATE TABLE t_no_sorting_key
(
    id UInt64,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 1, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_no_sorting_key SELECT number, 100000 - number, concat('one row', toString(number)) FROM numbers(5000);
INSERT INTO t_no_sorting_key SELECT number, 100000 - number, concat('two row', toString(number)) FROM numbers(5000, 5000);

OPTIMIZE TABLE t_no_sorting_key FINAL;

-- Rows, whether the row ids of the index match the data, and the number of projection rows that match their parent rows.
SELECT 'merge that keeps all rows', (SELECT count() FROM t_no_sorting_key),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_no_sorting_key, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_no_sorting_key)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_no_sorting_key l JOIN mergeTreeProjection(currentDatabase(), t_no_sorting_key, p) r USING (id));

INSERT INTO t_no_sorting_key SELECT number, 100000 - number, concat('three row', toString(number)) FROM numbers(10000, 5000);

DELETE FROM t_no_sorting_key WHERE id % 3 = 0 OR id BETWEEN 7000 AND 7999;

OPTIMIZE TABLE t_no_sorting_key FINAL;

SELECT 'merge that applies lightweight deletes', (SELECT count() FROM t_no_sorting_key),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_no_sorting_key, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_no_sorting_key)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_no_sorting_key l JOIN mergeTreeProjection(currentDatabase(), t_no_sorting_key, p) r USING (id));

SELECT count() FROM mergeTreeProjection(currentDatabase(), t_no_sorting_key, p);
SELECT count() FROM t_no_sorting_key WHERE hasToken(text, 'two') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_no_sorting_key WHERE hasPhrase(text, 'three row14999') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_no_sorting_key WHERE hasPhrase(text, 'two row7500') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT id FROM t_no_sorting_key WHERE v = 100000 - 14999 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'text indexes merged, rebuilt; projections merged, rebuilt';
SELECT ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'], ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections']
FROM system.part_log
WHERE database = currentDatabase() AND table = 't_no_sorting_key' AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj'
ORDER BY event_time_microseconds;

DROP TABLE t_no_sorting_key;
