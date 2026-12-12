-- Random settings limits: merge_max_block_size=(1024, None)
-- Vertical merges that only drop rows: text indexes of key columns and of gathered columns, projections with `_part_offset`
-- (the nested merge of projection parts is horizontal, because it filters rows), TTL DELETE and a merge that drops all rows.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET enable_analyzer = 1;
-- Queries with `force_data_skipping_indices` must not be analyzed for reading from the projections.
SET optimize_use_projections = 0;

DROP TABLE IF EXISTS t_vertical_most;
DROP TABLE IF EXISTS t_vertical_few;

-- `idx_key` is over a column of the sorting key, `idx_text` and the columns of the projection are gathered.
CREATE TABLE t_vertical_most
(
    id UInt64,
    k String,
    version UInt64,
    text String,
    v UInt64,
    INDEX idx_key (k) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, text, _part_offset ORDER BY v)
)
ENGINE = ReplacingMergeTree(version) ORDER BY (id, k)
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE t_vertical_few AS t_vertical_most
ENGINE = ReplacingMergeTree(version) ORDER BY (id, k)
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

-- Three quarters of the source rows survive: all indexes and the projection are merged.
INSERT INTO t_vertical_most SELECT number, concat('key', toString(number % 100), ' kk', toString(number)), 1, concat('old row', toString(number), ' tail'), number * 7 FROM numbers(30000);
INSERT INTO t_vertical_most SELECT number, concat('key', toString(number % 100), ' kk', toString(number)), 2, concat('new row', toString(number), ' tail'), number * 7 + 1 FROM numbers(0, 30000, 3);

-- A twelfth of the source rows survives: the index of the gathered column is built for the resulting part,
-- while the index of the key column and the projection are merged.
INSERT INTO t_vertical_few SELECT number % 1000, concat('key', toString(number % 100), ' kk', toString(number % 1000)), intDiv(number, 1000),
    concat('row ', toString(number % 1000), ' version ', toString(intDiv(number, 1000))), number
FROM numbers(12000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 1000, min_insert_block_size_bytes = 0;

OPTIMIZE TABLE t_vertical_most FINAL;
OPTIMIZE TABLE t_vertical_few FINAL;

-- Rows, whether the row ids of both indexes match the data, and the number of projection rows that match their parent rows.
SELECT 'most rows survive', (SELECT count() FROM t_vertical_most),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_vertical_most, idx_key))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(k))) AS token, _part_offset FROM t_vertical_most)),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_vertical_most, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_vertical_most)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v AND l.text = r.text) FROM t_vertical_most l JOIN mergeTreeProjection(currentDatabase(), t_vertical_most, p) r USING (id));

SELECT 'few rows survive', (SELECT count() FROM t_vertical_few),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_vertical_few, idx_key))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(k))) AS token, _part_offset FROM t_vertical_few)),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_vertical_few, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_vertical_few)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v AND l.text = r.text) FROM t_vertical_few l JOIN mergeTreeProjection(currentDatabase(), t_vertical_few, p) r USING (id));

SELECT count() FROM t_vertical_most WHERE hasToken(k, 'key7') SETTINGS force_data_skipping_indices = 'idx_key';
SELECT count() FROM t_vertical_most WHERE hasPhrase(text, 'new row2997') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_most WHERE hasPhrase(text, 'old row2997') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_most WHERE hasToken(text, 'old') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_few WHERE hasToken(k, 'key7') SETTINGS force_data_skipping_indices = 'idx_key';
SELECT count() FROM t_vertical_few WHERE hasPhrase(text, 'version 11') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_few WHERE hasPhrase(text, 'version 10') SETTINGS force_data_skipping_indices = 'idx_text';

-- A projection in a table without text indexes.
DROP TABLE IF EXISTS t_vertical_projection;

CREATE TABLE t_vertical_projection
(
    id UInt64,
    version UInt64,
    v UInt64,
    s String,
    PROJECTION p (SELECT id, v, s, _part_offset ORDER BY v)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_vertical_projection SELECT number, 1, number * 7, 'old' || toString(number) FROM numbers(10000);
INSERT INTO t_vertical_projection SELECT number, 2, number * 7 + 1, 'new' || toString(number) FROM numbers(0, 10000, 3);

OPTIMIZE TABLE t_vertical_projection FINAL;

SELECT 'projection only', (SELECT count() FROM t_vertical_projection), (SELECT count() FROM mergeTreeProjection(currentDatabase(), t_vertical_projection, p)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v AND l.s = r.s) FROM t_vertical_projection l JOIN mergeTreeProjection(currentDatabase(), t_vertical_projection, p) r USING (id));

-- TTL DELETE of scattered rows and of a range of rows.
DROP TABLE IF EXISTS t_vertical_ttl;

CREATE TABLE t_vertical_ttl
(
    id UInt64,
    d DateTime,
    text String,
    v UInt64,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1;

INSERT INTO t_vertical_ttl SELECT number, if(number % 3 = 0 OR number BETWEEN 1000 AND 2500, toDateTime('2001-01-01 00:00:00'), toDateTime('2101-01-01 00:00:00')),
    concat('payload row', toString(number), ' band', toString(intDiv(number, 500))), number * 7 FROM numbers(5000);
INSERT INTO t_vertical_ttl SELECT number, if(number % 3 = 0, toDateTime('2001-01-01 00:00:00'), toDateTime('2101-01-01 00:00:00')),
    concat('payload row', toString(number), ' band', toString(intDiv(number, 500))), number * 7 FROM numbers(5000, 5000);

ALTER TABLE t_vertical_ttl MODIFY TTL d SETTINGS materialize_ttl_after_modify = 0;

OPTIMIZE TABLE t_vertical_ttl FINAL;

SELECT 'TTL DELETE', (SELECT count() FROM t_vertical_ttl),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_vertical_ttl, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_vertical_ttl)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_vertical_ttl l JOIN mergeTreeProjection(currentDatabase(), t_vertical_ttl, p) r USING (id));

SELECT count() FROM t_vertical_ttl WHERE hasToken(text, 'band3') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_ttl WHERE hasToken(text, 'band5') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_vertical_ttl WHERE hasPhrase(text, 'row9998 band19') SETTINGS force_data_skipping_indices = 'idx_text';

-- All rows are dropped by the merge.
DROP TABLE IF EXISTS t_vertical_drops_all;

CREATE TABLE t_vertical_drops_all
(
    id UInt64,
    sign Int8,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    PROJECTION p (SELECT id, _part_offset ORDER BY id)
)
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS index_granularity = 256, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild', remove_empty_parts = 0;

INSERT INTO t_vertical_drops_all SELECT number, 1, 'payload row' || toString(number) FROM numbers(2000);
INSERT INTO t_vertical_drops_all SELECT number, -1, 'payload row' || toString(number) FROM numbers(2000);

OPTIMIZE TABLE t_vertical_drops_all FINAL;

SELECT 'all rows are dropped', (SELECT count() FROM t_vertical_drops_all), (SELECT count() FROM t_vertical_drops_all WHERE hasToken(text, 'payload')),
    (SELECT count() FROM mergeTreeProjection(currentDatabase(), t_vertical_drops_all, p));
CHECK TABLE t_vertical_drops_all SETTINGS check_query_single_value_result = 1;

SYSTEM FLUSH LOGS part_log;

SELECT 'text indexes merged, rebuilt; projections merged, rebuilt';
SELECT table, merge_algorithm, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'], ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections']
FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_vertical_%' AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj'
ORDER BY table;

DROP TABLE t_vertical_most;
DROP TABLE t_vertical_few;
DROP TABLE t_vertical_projection;
DROP TABLE t_vertical_ttl;
DROP TABLE t_vertical_drops_all;
