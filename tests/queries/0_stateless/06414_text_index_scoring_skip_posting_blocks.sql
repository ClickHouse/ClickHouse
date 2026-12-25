-- Tags: no-parallel-replicas

-- The text index analysis decodes only the needed packed blocks of a compressed posting list, see `06071_text_index_analysis_skip_posting_blocks`.
-- With `scoring = 'bm25'` the segment header has extra fields and the weights follow the Index Section, so check that
-- the same blocks are skipped as without weights and that the results do not change.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
-- The assertions on the decoded blocks count what one query decodes, so keep them independent of the server-wide postings cache.
SET use_text_index_postings_cache = 0;
SET use_skip_indexes_on_data_read = 1;
SET max_rows_to_read = 0;
-- A reversed sorting key moves the granule boundaries relative to the packed blocks, which changes the counts.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab_pfor;
DROP TABLE IF EXISTS tab_bitpacking;

CREATE TABLE tab_pfor
(
    id UInt64,
    s String,
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', posting_list_block_size = 1048576, scoring = 'bm25')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = '100Mi', allow_experimental_text_index_scoring = 1;

CREATE TABLE tab_bitpacking
(
    id UInt64,
    s String,
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 1048576, scoring = 'bm25')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = '100Mi', allow_experimental_text_index_scoring = 1;

-- 'freq' is in every even row (391 packed blocks) with weights from 1 to 7 and rare outliers of 300,
-- 'rare' in 2 rows (embedded into the dictionary) and 'sparse' in 20 rows (a posting list of its own).
INSERT INTO tab_pfor SELECT number, concat(
    if(number % 2 = 0, repeat('freq ', if(number % 9973 = 0, 300, 1 + number % 7)), ''),
    if(number IN (1000, 77778), 'rare ', ''),
    if(number % 5000 = 0, 'sparse sparse ', ''),
    'w') FROM numbers(100000);

INSERT INTO tab_bitpacking SELECT * FROM tab_pfor;

OPTIMIZE TABLE tab_pfor FINAL;
OPTIMIZE TABLE tab_bitpacking FINAL;

SELECT 'The posting list has weights';
SELECT count(), min(weight), max(weight) FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s) WHERE token = 'freq';
SELECT count(), min(weight), max(weight) FROM mergeTreeTextIndex(currentDatabase(), tab_bitpacking, idx_s) WHERE token = 'freq';

SELECT 'All, embedded postings folded first';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS log_comment = 'scoring_skip_blocks_01_pfor_all_embedded';
SELECT sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS log_comment = 'scoring_skip_blocks_02_bitpacking_all_embedded';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'All, a read posting list folded first';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['sparse', 'freq']) SETTINGS log_comment = 'scoring_skip_blocks_03_pfor_all_read';
SELECT sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['sparse', 'freq']) SETTINGS log_comment = 'scoring_skip_blocks_04_bitpacking_all_read';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['sparse', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'Readable rows';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS log_comment = 'scoring_skip_blocks_05_pfor_readable';
SELECT sum(id) FROM tab_bitpacking WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS log_comment = 'scoring_skip_blocks_06_bitpacking_readable';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS use_skip_indexes = 0;

-- The second query finds the compressed segment in the cache and decodes all its blocks, the third one finds the bitmap.
SELECT 'Repeated reads through the postings cache';
SET use_text_index_postings_cache = 1;
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['sparse', 'freq']);
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq');
SELECT sum(id) FROM tab_pfor WHERE hasToken(s, 'freq');
SELECT sum(id) FROM tab_pfor WHERE hasToken(s, 'freq') SETTINGS use_skip_indexes = 0;

SYSTEM FLUSH LOGS query_log;

SELECT 'Decoded and skipped blocks';
SELECT
    log_comment,
    ProfileEvents['TextIndexAnalysisPackedBlocksDecoded'] AS decoded,
    ProfileEvents['TextIndexAnalysisPackedBlocksSkipped'] AS skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'scoring_skip_blocks_%'
ORDER BY log_comment;

DROP TABLE tab_pfor;
DROP TABLE tab_bitpacking;
