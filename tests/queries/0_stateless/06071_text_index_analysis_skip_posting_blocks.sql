-- Tags: no-parallel-replicas

-- Tests that the text index analysis decodes only the packed blocks of a compressed posting list that can change
-- the folded postings: blocks without readable rows are skipped, and for `All` queries also blocks without rows
-- of the postings folded so far. The query results must not change.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
-- The assertions on the decoded blocks count what one query decodes, so keep them independent of the server-wide postings cache.
SET use_text_index_postings_cache = 0;
-- Analyze the index once per query: plan-time analysis (forced by row limits) makes the trivial count analyze it again.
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
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', posting_list_block_size = 1048576)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = '100Mi';

CREATE TABLE tab_bitpacking
(
    id UInt64,
    s String,
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 1048576)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1024, index_granularity_bytes = '100Mi';

-- 'freq' is in every even row (391 packed blocks), 'rare' in 2 rows (embedded into the dictionary),
-- 'sparse' in 20 rows (a posting list of its own) and 'mid' in every 97th row.
INSERT INTO tab_pfor SELECT number, concat(
    if(number % 2 = 0, 'freq ', ''),
    if(number IN (1000, 77778), 'rare ', ''),
    if(number % 5000 = 0, 'sparse ', ''),
    if(number % 97 = 0, 'mid ', ''),
    'w') FROM numbers(100000);

INSERT INTO tab_bitpacking SELECT * FROM tab_pfor;

OPTIMIZE TABLE tab_pfor FINAL;
OPTIMIZE TABLE tab_bitpacking FINAL;

SELECT 'All, embedded postings folded first';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS log_comment = 'skip_blocks_01_pfor_all_embedded';
SELECT sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS log_comment = 'skip_blocks_02_bitpacking_all_embedded';
SELECT count() FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS log_comment = 'skip_blocks_03_pfor_all_embedded_count';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'All, a read posting list folded first';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['sparse', 'freq']) SETTINGS log_comment = 'skip_blocks_04_pfor_all_read';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['sparse', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'All, more folded rows than half of the blocks';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mid', 'freq']) SETTINGS log_comment = 'skip_blocks_05_pfor_all_dense';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mid', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'Readable rows';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS log_comment = 'skip_blocks_06_pfor_readable';
SELECT sum(id) FROM tab_bitpacking WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS log_comment = 'skip_blocks_07_bitpacking_readable';
SELECT count() FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS log_comment = 'skip_blocks_08_pfor_readable_count';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasToken(s, 'freq') SETTINGS use_skip_indexes = 0;

SELECT 'Readable rows, more than half of them';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND hasToken(s, 'freq') SETTINGS log_comment = 'skip_blocks_09_pfor_readable_most';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND hasToken(s, 'freq') SETTINGS use_skip_indexes = 0;

SELECT 'Any, readable rows';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasAnyTokens(s, ['freq', 'mid']) SETTINGS log_comment = 'skip_blocks_10_pfor_any_readable';
SELECT sum(id) FROM tab_pfor WHERE id >= 30000 AND id < 31000 AND hasAnyTokens(s, ['freq', 'mid']) SETTINGS use_skip_indexes = 0;

SELECT 'All and Any share a token';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) OR hasAnyTokens(s, ['freq', 'mid']) SETTINGS log_comment = 'skip_blocks_11_pfor_all_or_any';
SELECT sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) OR hasAnyTokens(s, ['freq', 'mid']) SETTINGS use_skip_indexes = 0;

SELECT 'Analysis at plan time and again in the trivial count reads the segment once';
SELECT count() FROM tab_pfor WHERE hasAllTokens(s, ['rare', 'freq']) SETTINGS use_skip_indexes_on_data_read = 0, log_comment = 'repeated_analysis_pfor';

SYSTEM FLUSH LOGS query_log;

SELECT 'Decoded and skipped blocks';
SELECT
    log_comment,
    ProfileEvents['TextIndexAnalysisPackedBlocksDecoded'] AS decoded,
    ProfileEvents['TextIndexAnalysisPackedBlocksSkipped'] AS skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'skip_blocks_%'
ORDER BY log_comment;

SELECT ProfileEvents['TextIndexReadPostings']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'repeated_analysis_pfor';

DROP TABLE tab_pfor;
DROP TABLE tab_bitpacking;
