-- A merge that drops rows chooses the format of a merged posting list by the number of surviving row ids:
-- up to 6 row ids are embedded into the dictionary, up to 12 are written raw, larger lists are encoded in blocks.
-- The merged text index must be identical to the index rebuilt for the resulting part.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_formats_merged;
DROP TABLE IF EXISTS t_formats_rebuilt;

CREATE TABLE t_formats_merged
(
    id UInt64,
    version UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1, posting_list_block_size = 128, posting_list_codec = 'pfor') GRANULARITY 1
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 1;

CREATE TABLE t_formats_rebuilt AS t_formats_merged
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 256, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    enable_vertical_merge_algorithm = 0, merge_text_indexes_and_projections_on_delete_only_merges = 0;

-- Same data in both tables. In the group `intDiv(id, 1000)` of the first insert the first `sizes[group]` rows have
-- the token 'from<size>to<keep>', and the second insert replaces all of them but the first `keeps[group]`.
-- The token 'split' is in 100 rows of the first insert, of which 3 survive, and in 5 rows of the second insert.
INSERT INTO t_formats_merged
WITH [200, 200, 200, 200, 200, 200, 200, 12, 12, 7, 6] AS sizes, [188, 13, 12, 7, 6, 1, 0, 7, 6, 6, 1] AS keeps, intDiv(number, 1000) + 1 AS g
SELECT number, 1, concat('base ',
    multiIf(number >= 11000, if(number < 11100, 'split', 'other'), number % 1000 < sizes[g], concat('from', toString(sizes[g]), 'to', toString(keeps[g])), 'other'), ' tail')
FROM numbers(12000);

INSERT INTO t_formats_merged
WITH [200, 200, 200, 200, 200, 200, 200, 12, 12, 7, 6] AS sizes, [188, 13, 12, 7, 6, 1, 0, 7, 6, 6, 1] AS keeps, intDiv(number, 1000) + 1 AS g
SELECT number, 2, if(number >= 20000, 'split fresh', 'gone')
FROM numbers(20005)
WHERE (number < 11000 AND number % 1000 < sizes[g] AND number % 1000 >= keeps[g]) OR (number >= 11003 AND number < 11100) OR number >= 20000;

INSERT INTO t_formats_rebuilt
WITH [200, 200, 200, 200, 200, 200, 200, 12, 12, 7, 6] AS sizes, [188, 13, 12, 7, 6, 1, 0, 7, 6, 6, 1] AS keeps, intDiv(number, 1000) + 1 AS g
SELECT number, 1, concat('base ',
    multiIf(number >= 11000, if(number < 11100, 'split', 'other'), number % 1000 < sizes[g], concat('from', toString(sizes[g]), 'to', toString(keeps[g])), 'other'), ' tail')
FROM numbers(12000);

INSERT INTO t_formats_rebuilt
WITH [200, 200, 200, 200, 200, 200, 200, 12, 12, 7, 6] AS sizes, [188, 13, 12, 7, 6, 1, 0, 7, 6, 6, 1] AS keeps, intDiv(number, 1000) + 1 AS g
SELECT number, 2, if(number >= 20000, 'split fresh', 'gone')
FROM numbers(20005)
WHERE (number < 11000 AND number % 1000 < sizes[g] AND number % 1000 >= keeps[g]) OR (number >= 11003 AND number < 11100) OR number >= 20000;

OPTIMIZE TABLE t_formats_merged FINAL;
OPTIMIZE TABLE t_formats_rebuilt FINAL;

SELECT 'rows', (SELECT count() FROM t_formats_merged), (SELECT count() FROM t_formats_rebuilt);

SELECT 'token, cardinality, blocks, embedded, raw, compressed';
SELECT token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings
FROM mergeTreeTextIndex(currentDatabase(), t_formats_merged, idx_text)
WHERE token LIKE 'from%' OR token IN ('split', 'gone', 'base')
ORDER BY cardinality DESC, token;

SELECT 'merged index equals the rebuilt index';
SELECT
    (SELECT groupArray((token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions))
     FROM (SELECT token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions
           FROM mergeTreeTextIndex(currentDatabase(), t_formats_merged, idx_text) ORDER BY token, row_id))
    =
    (SELECT groupArray((token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions))
     FROM (SELECT token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions
           FROM mergeTreeTextIndex(currentDatabase(), t_formats_rebuilt, idx_text) ORDER BY token, row_id));

SELECT 'row ids match the data';
SELECT
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_formats_merged, idx_text))
    =
    (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_formats_merged));

SELECT 'search';
SELECT count() FROM t_formats_merged WHERE hasToken(text, 'from200to7') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_formats_merged WHERE hasToken(text, 'from200to0') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_formats_merged WHERE hasPhrase(text, 'from200to6 tail') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_formats_merged WHERE hasPhrase(text, 'split fresh') SETTINGS force_data_skipping_indices = 'idx_text';

SYSTEM FLUSH LOGS part_log;

SELECT 'merged, not rebuilt';
SELECT table, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'] FROM system.part_log
WHERE database = currentDatabase() AND table IN ('t_formats_merged', 't_formats_rebuilt') AND event_type = 'MergeParts' AND error = 0
ORDER BY table;

DROP TABLE t_formats_merged;
DROP TABLE t_formats_rebuilt;
