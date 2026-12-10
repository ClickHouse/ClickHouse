-- Random settings limits: merge_max_block_size=(1024, None)
-- A merge that drops contiguous ranges of rows. A token whose rows are all dropped is recognized by the row ranges
-- of its posting list segments (or by its embedded row ids) without decoding the posting list, and a dictionary block
-- left without tokens is skipped. The merged text index must be identical to the index rebuilt for the resulting part.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_ranges_horizontal;
DROP TABLE IF EXISTS t_ranges_vertical;
DROP TABLE IF EXISTS t_ranges_rebuilt;

CREATE TABLE t_ranges_horizontal
(
    id UInt64,
    version UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1, posting_list_block_size = 128, dictionary_block_size = 64) GRANULARITY 1
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 1;

CREATE TABLE t_ranges_vertical AS t_ranges_horizontal
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1;

CREATE TABLE t_ranges_rebuilt AS t_ranges_horizontal
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 0;

-- Same data in all tables. Tokens of the first insert: 'common' in every row, 'band<N>' in 1000 consecutive rows
-- (several posting list segments), 'mid<N>' in 10 consecutive rows (raw postings), 'u<N>' in one row (embedded postings).
-- The second insert replaces the ids [5000, 15000), [20000, 20005) and [29990, 30000).
INSERT INTO t_ranges_horizontal SELECT number, 1,
    concat('common band', toString(intDiv(number, 1000)), ' mid', toString(intDiv(number, 10)), ' u', toString(number), ' common') FROM numbers(30000);
INSERT INTO t_ranges_horizontal SELECT number, 2, concat('fresh x', toString(number)) FROM numbers(30000)
WHERE (number >= 5000 AND number < 15000) OR (number >= 20000 AND number < 20005) OR number >= 29990;

INSERT INTO t_ranges_vertical SELECT number, 1,
    concat('common band', toString(intDiv(number, 1000)), ' mid', toString(intDiv(number, 10)), ' u', toString(number), ' common') FROM numbers(30000);
INSERT INTO t_ranges_vertical SELECT number, 2, concat('fresh x', toString(number)) FROM numbers(30000)
WHERE (number >= 5000 AND number < 15000) OR (number >= 20000 AND number < 20005) OR number >= 29990;

INSERT INTO t_ranges_rebuilt SELECT number, 1,
    concat('common band', toString(intDiv(number, 1000)), ' mid', toString(intDiv(number, 10)), ' u', toString(number), ' common') FROM numbers(30000);
INSERT INTO t_ranges_rebuilt SELECT number, 2, concat('fresh x', toString(number)) FROM numbers(30000)
WHERE (number >= 5000 AND number < 15000) OR (number >= 20000 AND number < 20005) OR number >= 29990;

OPTIMIZE TABLE t_ranges_horizontal FINAL;
OPTIMIZE TABLE t_ranges_vertical FINAL;
OPTIMIZE TABLE t_ranges_rebuilt FINAL;

SELECT 'rows', (SELECT count() FROM t_ranges_horizontal), (SELECT count() FROM t_ranges_vertical), (SELECT count() FROM t_ranges_rebuilt);

SELECT 'merged indexes equal the rebuilt index';
SELECT
    (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions)))
     FROM mergeTreeTextIndex(currentDatabase(), t_ranges_horizontal, idx_text))
    =
    (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions)))
     FROM mergeTreeTextIndex(currentDatabase(), t_ranges_rebuilt, idx_text)),
    (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions)))
     FROM mergeTreeTextIndex(currentDatabase(), t_ranges_vertical, idx_text))
    =
    (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions)))
     FROM mergeTreeTextIndex(currentDatabase(), t_ranges_rebuilt, idx_text));

SELECT 'row ids match the data';
SELECT
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_ranges_horizontal, idx_text))
    =
    (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_ranges_horizontal));

SELECT 'tokens of dropped ranges';
SELECT count() FROM mergeTreeTextIndex(currentDatabase(), t_ranges_horizontal, idx_text) WHERE token IN ('band5', 'band14', 'mid500', 'mid1499', 'mid2999', 'u5000', 'u14999', 'u20004', 'u29990');
SELECT count() FROM mergeTreeTextIndex(currentDatabase(), t_ranges_vertical, idx_text) WHERE token IN ('band5', 'band14', 'mid500', 'mid1499', 'mid2999', 'u5000', 'u14999', 'u20004', 'u29990');

SELECT 'tokens of surviving rows';
SELECT token, cardinality FROM mergeTreeTextIndex(currentDatabase(), t_ranges_horizontal, idx_text)
WHERE token IN ('common', 'fresh', 'band4', 'band15', 'band20', 'band29', 'mid499', 'mid2000', 'u4999', 'u20005') ORDER BY token;

SELECT 'search';
SELECT count() FROM t_ranges_horizontal WHERE hasToken(text, 'band7') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_ranges_horizontal WHERE hasToken(text, 'band20') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_ranges_vertical WHERE hasToken(text, 'band20') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_ranges_horizontal WHERE hasPhrase(text, 'band20 mid2000') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_ranges_vertical WHERE hasPhrase(text, 'band20 mid2000') SETTINGS force_data_skipping_indices = 'idx_text';

SYSTEM FLUSH LOGS part_log;

SELECT 'merged, not rebuilt';
SELECT table, merge_algorithm, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'] FROM system.part_log
WHERE database = currentDatabase() AND table IN ('t_ranges_horizontal', 't_ranges_vertical', 't_ranges_rebuilt') AND event_type = 'MergeParts' AND error = 0
ORDER BY table;

DROP TABLE t_ranges_horizontal;
DROP TABLE t_ranges_vertical;
DROP TABLE t_ranges_rebuilt;
