-- Tags: no-parallel-replicas

-- Tests that the text index analysis keeps only the rows of the postings folded so far from the packed blocks
-- that it decodes for `All` queries. The query results must not change.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
-- The assertions on the decoded blocks count what one query decodes, so keep them independent of the server-wide postings cache.
SET use_text_index_postings_cache = 0;
-- Analyze the index once per query: plan-time analysis (forced by row limits) analyzes it again.
SET use_skip_indexes_on_data_read = 1;
SET max_rows_to_read = 0;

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

-- 'freq' is in every even row (391 packed blocks). Half of the rows of 'mixed' (31 rows, at most one in a block of 'freq')
-- and of 'cluster' (100 rows in a row, so many of them in one block) have no 'freq', and no row of 'odd' (20 rows) has it.
INSERT INTO tab_pfor SELECT number, concat(
    if(number % 2 = 0, 'freq ', ''),
    if(number % 3333 = 0, 'mixed ', ''),
    if(number BETWEEN 40000 AND 40099, 'cluster ', ''),
    if(number % 5000 = 1, 'odd ', ''),
    'w') FROM numbers(100000);

INSERT INTO tab_bitpacking SELECT * FROM tab_pfor;

OPTIMIZE TABLE tab_pfor FINAL;
OPTIMIZE TABLE tab_bitpacking FINAL;

SELECT 'At most one folded row in a block';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mixed', 'freq']) SETTINGS log_comment = 'filter_rows_1_pfor_mixed';
SELECT count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['mixed', 'freq']) SETTINGS log_comment = 'filter_rows_2_bitpacking_mixed';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mixed', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'Many folded rows in a block';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['cluster', 'freq']) SETTINGS log_comment = 'filter_rows_3_pfor_cluster';
SELECT count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['cluster', 'freq']) SETTINGS log_comment = 'filter_rows_4_bitpacking_cluster';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['cluster', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'No folded row in the decoded blocks';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['odd', 'freq']) SETTINGS log_comment = 'filter_rows_5_pfor_odd';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['odd', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'Two queries share a token';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mixed', 'freq']) OR hasAllTokens(s, ['cluster', 'freq']) SETTINGS log_comment = 'filter_rows_6_pfor_two_queries';
SELECT count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['mixed', 'freq']) OR hasAllTokens(s, ['cluster', 'freq']) SETTINGS use_skip_indexes = 0;

SELECT 'The filtered rows are not cached as the whole posting list';
SELECT count() FROM tab_pfor WHERE hasAllTokens(s, ['mixed', 'freq']) SETTINGS use_text_index_postings_cache = 1;
SELECT count() FROM tab_pfor WHERE hasToken(s, 'freq') SETTINGS use_text_index_postings_cache = 1;
SELECT count() FROM tab_pfor WHERE hasAllTokens(s, ['cluster', 'freq']) SETTINGS use_text_index_postings_cache = 1;

SYSTEM FLUSH LOGS query_log;

SELECT 'Some blocks are decoded and some are skipped';
SELECT
    log_comment,
    ProfileEvents['TextIndexAnalysisPackedBlocksDecoded'] > 0 AS decoded,
    ProfileEvents['TextIndexAnalysisPackedBlocksSkipped'] > 0 AS skipped
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'filter_rows_%'
ORDER BY log_comment;

DROP TABLE tab_pfor;
DROP TABLE tab_bitpacking;
