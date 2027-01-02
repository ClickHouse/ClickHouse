-- A text index with `coarse_granularity` stores blocks of rows, which cannot be remapped to the rows of a merged part,
-- so every merge builds it from the rows of the merged part. A temporary segment of the build is written after a block
-- of `merge_max_block_size` rows (tiny `text_index_max_processed_tokens_before_flush`), which ends in the middle of
-- a block of 16 rows, so the merge of the segments sees that block in two of them.

SET force_primary_key_reverse_order = 0;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', posting_list_block_size = 128, coarse_granularity = 16)
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_coarse_granularity = 1, index_granularity = 1024, index_granularity_bytes = '100Mi',
    max_bytes_to_merge_at_max_space_in_pool = 1, text_index_max_processed_tokens_before_flush = 7, merge_max_block_size = 1000;

INSERT INTO tab SELECT number, concat('w', toString(number % 5), if(number % 37 = 0, ' sparse', ''), if(number BETWEEN 3000 AND 7000, ' mid', ''))
FROM numbers(0, 5003);
INSERT INTO tab SELECT number, concat('w', toString(number % 5), if(number % 37 = 0, ' sparse', ''), if(number BETWEEN 3000 AND 7000, ' mid', ''))
FROM numbers(5003, 4999);

-- The stored posting list of every token is the set of blocks of 16 rows of its part that contain it.
CREATE VIEW mismatches AS
SELECT count() FROM
(
    SELECT part_name, token, arraySort(groupArray(row_id)) AS blocks
    FROM mergeTreeTextIndex(currentDatabase(), tab, idx)
    GROUP BY part_name, token
) AS stored
FULL OUTER JOIN
(
    SELECT _part AS part_name, token, arraySort(groupUniqArray(toUInt32(intDiv(_part_offset, 16)))) AS blocks
    FROM tab ARRAY JOIN arrayDistinct(tokens(s, 'splitByNonAlpha')) AS token
    GROUP BY part_name, token
) AS expected USING (part_name, token)
WHERE stored.blocks != expected.blocks;

CREATE VIEW results AS
SELECT
    (SELECT (count(), sum(id)) FROM tab WHERE hasToken(s, 'sparse')) = (SELECT (count(), sum(id)) FROM tab WHERE hasToken(s, 'sparse') SETTINGS use_skip_indexes = 0) AS sparse,
    (SELECT (count(), sum(id)) FROM tab WHERE hasAllTokens(s, ['sparse', 'mid'])) = (SELECT (count(), sum(id)) FROM tab WHERE hasAllTokens(s, ['sparse', 'mid']) SETTINGS use_skip_indexes = 0) AS sparse_and_mid,
    (SELECT (count(), sum(id)) FROM tab WHERE hasAnyTokens(s, ['sparse', 'w3'])) = (SELECT (count(), sum(id)) FROM tab WHERE hasAnyTokens(s, ['sparse', 'w3']) SETTINGS use_skip_indexes = 0) AS sparse_or_w3;

SELECT 'inserted parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;
SELECT 'mismatches', * FROM mismatches;
SELECT 'results', * FROM results;

OPTIMIZE TABLE tab FINAL;

SELECT 'merged parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;
SELECT 'mismatches', * FROM mismatches;
SELECT 'results', * FROM results;

SYSTEM FLUSH LOGS part_log;

SELECT 'text index rebuilt, not merged', ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'],
    ProfileEvents['TextIndexTemporarySegmentsWritten'] > 1 FROM system.part_log
WHERE database = currentDatabase() AND table = 'tab' AND event_type = 'MergeParts' AND error = 0
ORDER BY event_time_microseconds DESC LIMIT 1;

-- A merge that drops rows builds the index from the surviving rows.
DELETE FROM tab WHERE id % 3 = 0;
OPTIMIZE TABLE tab FINAL;

SELECT 'rows after delete', count() FROM tab;
SELECT 'mismatches', * FROM mismatches;
SELECT 'results', * FROM results;

-- Materialization of a new index builds it from the rows of every part.
ALTER TABLE tab DROP INDEX idx;
ALTER TABLE tab ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', coarse_granularity = 16);
ALTER TABLE tab MATERIALIZE INDEX idx;

SELECT 'mismatches', * FROM mismatches;
SELECT 'results', * FROM results;

DROP VIEW mismatches;
DROP VIEW results;
DROP TABLE tab;
