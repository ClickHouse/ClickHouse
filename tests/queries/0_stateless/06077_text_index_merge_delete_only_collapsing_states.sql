-- Merges of `CollapsingMergeTree` and `VersionedCollapsingMergeTree` where a part cancels a state and writes a new one
-- for the same key, so that a key keeps a row from the middle of its rows. Text indexes and projections with `_part_offset` are merged.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET enable_analyzer = 1;
-- Queries with `force_data_skipping_indices` must not be analyzed for reading from the projections.
SET optimize_use_projections = 0;

DROP TABLE IF EXISTS t_collapsing_states;

CREATE TABLE t_collapsing_states
(
    id UInt64,
    sign Int8,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

-- The second insert replaces the state of every third key, the third insert replaces the state of every sixth key again,
-- and the fourth insert cancels some of the keys that still have the first state.
INSERT INTO t_collapsing_states SELECT number, 1, number, concat('state a', toString(number), ' gen one') FROM numbers(3000);
INSERT INTO t_collapsing_states SELECT number, s, number + (s = 1), if(s = -1, concat('state a', toString(number), ' gen one'), concat('state b', toString(number), ' gen two'))
FROM numbers(0, 3000, 3) ARRAY JOIN [-1, 1] AS s;
INSERT INTO t_collapsing_states SELECT number, s, number + 2 * (s = 1), if(s = -1, concat('state b', toString(number), ' gen two'), concat('state c', toString(number), ' gen three'))
FROM numbers(0, 3000, 6) ARRAY JOIN [-1, 1] AS s;
INSERT INTO t_collapsing_states SELECT number, -1, number, concat('state a', toString(number), ' gen one') FROM numbers(1, 3000, 30);

OPTIMIZE TABLE t_collapsing_states FINAL;

-- Rows, their signs, whether the row ids of the index match the data, and the number of projection rows that match their parent rows.
SELECT 'collapsing', (SELECT (count(), sum(sign)) FROM t_collapsing_states),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_collapsing_states, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_collapsing_states)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_collapsing_states l JOIN mergeTreeProjection(currentDatabase(), t_collapsing_states, p) r USING (id));

SELECT count() FROM t_collapsing_states WHERE hasPhrase(text, 'gen one') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_collapsing_states WHERE hasPhrase(text, 'gen two') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_collapsing_states WHERE hasPhrase(text, 'gen three') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_collapsing_states WHERE hasToken(text, 'a31') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT id, v FROM t_collapsing_states WHERE hasToken(text, 'c6') SETTINGS force_data_skipping_indices = 'idx_text';

DROP TABLE IF EXISTS t_versioned_states;

CREATE TABLE t_versioned_states
(
    id UInt64,
    sign Int8,
    ver UInt32,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_versioned_states SELECT number, 1, 1, number, concat('state a', toString(number), ' gen one') FROM numbers(3000);
INSERT INTO t_versioned_states SELECT number, s, if(s = -1, 1, 2), number + (s = 1), if(s = -1, concat('state a', toString(number), ' gen one'), concat('state b', toString(number), ' gen two'))
FROM numbers(0, 3000, 3) ARRAY JOIN [1, -1] AS s;
INSERT INTO t_versioned_states SELECT number, s, if(s = -1, 2, 3), number + 2 * (s = 1), if(s = -1, concat('state b', toString(number), ' gen two'), concat('state c', toString(number), ' gen three'))
FROM numbers(0, 3000, 6) ARRAY JOIN [1, -1] AS s;

OPTIMIZE TABLE t_versioned_states FINAL;

SELECT 'versioned collapsing', (SELECT (count(), sum(sign)) FROM t_versioned_states),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_versioned_states, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_versioned_states)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_versioned_states l JOIN mergeTreeProjection(currentDatabase(), t_versioned_states, p) r USING (id));

SELECT count() FROM t_versioned_states WHERE hasPhrase(text, 'gen one') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_versioned_states WHERE hasPhrase(text, 'gen two') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_versioned_states WHERE hasPhrase(text, 'gen three') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT id, ver, v FROM t_versioned_states WHERE hasToken(text, 'c6') SETTINGS force_data_skipping_indices = 'idx_text';

SYSTEM FLUSH LOGS part_log;

SELECT 'text indexes merged, rebuilt; projections merged, rebuilt';
SELECT table, merge_algorithm, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'], ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections']
FROM system.part_log
WHERE database = currentDatabase() AND table IN ('t_collapsing_states', 't_versioned_states') AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj'
ORDER BY table;

DROP TABLE t_collapsing_states;
DROP TABLE t_versioned_states;

-- Rows with an invalid sign. An INSERT validates the sign, so the rows are attached from a table without the validation.
-- The vertical merge keeps the rows of a part in the source order, so the text index is merged.
DROP TABLE IF EXISTS t_sign_source;
DROP TABLE IF EXISTS t_invalid_sign_vertical;

CREATE TABLE t_sign_source
(
    id UInt64,
    sign Int8,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, min_bytes_for_wide_part = 0;

CREATE TABLE t_invalid_sign_vertical AS t_sign_source
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1;

INSERT INTO t_sign_source VALUES (1, -1, 'first'), (1, 0, 'second'), (2, 1, 'third'), (2, 5, 'fourth'), (3, -1, 'fifth');

ALTER TABLE t_invalid_sign_vertical ATTACH PARTITION tuple() FROM t_sign_source;

OPTIMIZE TABLE t_invalid_sign_vertical FINAL;

SELECT 'invalid sign, vertical merge',
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_invalid_sign_vertical, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_invalid_sign_vertical));

SYSTEM FLUSH LOGS part_log;

SELECT merge_algorithm, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'] FROM system.part_log
WHERE database = currentDatabase() AND table = 't_invalid_sign_vertical' AND event_type = 'MergeParts' AND error = 0;

DROP TABLE t_invalid_sign_vertical;
DROP TABLE t_sign_source;

-- The horizontal merge emits a row with an invalid sign out of the source order. A projection is merged through
-- the same offset mapping as a text index, so the merge of a table with only a projection detects it as well.
DROP TABLE IF EXISTS t_sign_projection_source;
DROP TABLE IF EXISTS t_invalid_sign_projection;

CREATE TABLE t_sign_projection_source
(
    id UInt64,
    sign Int8,
    v UInt64,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1;

CREATE TABLE t_invalid_sign_projection AS t_sign_projection_source
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1,
    enable_vertical_merge_algorithm = 0, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_sign_projection_source VALUES (1, -1, 10), (1, 0, 20), (2, 1, 30);

ALTER TABLE t_invalid_sign_projection ATTACH PARTITION tuple() FROM t_sign_projection_source;

OPTIMIZE TABLE t_invalid_sign_projection FINAL; -- { serverError INCORRECT_DATA }

DROP TABLE t_invalid_sign_projection;

-- With the setting disabled the same merge rebuilds the projection and succeeds.
CREATE TABLE t_invalid_sign_projection AS t_sign_projection_source
ENGINE = CollapsingMergeTree(sign) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 0,
    enable_vertical_merge_algorithm = 0, deduplicate_merge_projection_mode = 'rebuild';

ALTER TABLE t_invalid_sign_projection ATTACH PARTITION tuple() FROM t_sign_projection_source;

OPTIMIZE TABLE t_invalid_sign_projection FINAL;

SELECT 'invalid sign, projection',
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_invalid_sign_projection l JOIN mergeTreeProjection(currentDatabase(), t_invalid_sign_projection, p) r USING (id, v))
    = (SELECT count() FROM t_invalid_sign_projection);

DROP TABLE t_invalid_sign_projection;
DROP TABLE t_sign_projection_source;
