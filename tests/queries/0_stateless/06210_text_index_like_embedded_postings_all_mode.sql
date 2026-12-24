-- A LIKE scan that matches a token with embedded postings must not count them twice for a `hasAllTokens` query on the same index,
-- otherwise the direct read skips the other tokens and returns rows without them.
-- https://github.com/ClickHouse/ClickHouse/issues/116593

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET enable_full_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_block_size = 128)
)
ENGINE = MergeTree
ORDER BY id;

-- 'rare' is in three rows, so its postings are embedded, and only the first of them has 'common'; 'common' spans several posting blocks.
INSERT INTO tab SELECT number, multiIf(number = 0, 'rare common', number IN (1, 2), 'rare other', 'common text') FROM numbers(1000);

SELECT 'hasAllTokens and LIKE';
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%';
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%' SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%' SETTINGS use_skip_indexes = 0;

SELECT 'hasAllTokens and ILIKE';
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg ILIKE '%RARE%';
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg ILIKE '%RARE%' SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT groupArray(id) FROM tab WHERE hasAllTokens(msg, 'rare common') AND msg ILIKE '%RARE%' SETTINGS use_skip_indexes = 0;

SELECT 'NOT hasAllTokens and LIKE';
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%';
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%' SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAllTokens(msg, 'rare common') AND msg LIKE '%rare%' SETTINGS use_skip_indexes = 0;

DROP TABLE tab;
