-- With `scoring = 'bm25'` the weights of a posting list segment follow its row ids and its Index Section.
-- Queries without scores read only the row ids, `mergeTreeTextIndex` and merges read the weights as well.
-- Both codecs, segments of several blocks with a tail block, blocks of weights equal to 1 and varied weights.

-- The row numbers in the posting lists follow the physical order of the rows.
SET force_primary_key_reverse_order = 0;
SET enable_analyzer = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_bitpacking;
DROP TABLE IF EXISTS tab_pfor;

CREATE TABLE tab_bitpacking
(
    id UInt32,
    s String,
    INDEX idx_s(s) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', posting_list_block_size = 300, scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1, index_granularity = 128;

CREATE TABLE tab_pfor
(
    id UInt32,
    s String,
    INDEX idx_s(s) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor', posting_list_block_size = 300, scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1, index_granularity = 128;

SYSTEM STOP MERGES tab_bitpacking;
SYSTEM STOP MERGES tab_pfor;

-- `a`: every row, 1-5 times; `b`: every 3rd row, 1-11 times; `c`: every 97th row; `u<n>`: every 50th row, once.
INSERT INTO tab_bitpacking SELECT number, concat(repeat('a ', number % 5 + 1), if(number % 3 = 0, repeat('b ', number % 11 + 1), ''), if(number % 97 = 0, 'c ', ''), 'u', toString(number % 50)) FROM numbers(3000);
INSERT INTO tab_bitpacking SELECT number, concat(repeat('a ', number % 5 + 1), if(number % 3 = 0, repeat('b ', number % 11 + 1), ''), if(number % 97 = 0, 'c ', ''), 'u', toString(number % 50)) FROM numbers(3000, 2000);
INSERT INTO tab_pfor SELECT * FROM tab_bitpacking;

DROP VIEW IF EXISTS expected_bitpacking;
DROP VIEW IF EXISTS expected_pfor;

CREATE VIEW expected_bitpacking AS
SELECT _part AS part_name, token, toUInt32(_part_offset) AS row_id, toUInt32(countEqual(t, token)) AS weight
FROM (SELECT _part, _part_offset, tokens(s, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token FROM tab_bitpacking);

CREATE VIEW expected_pfor AS
SELECT _part AS part_name, token, toUInt32(_part_offset) AS row_id, toUInt32(countEqual(t, token)) AS weight
FROM (SELECT _part, _part_offset, tokens(s, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token FROM tab_pfor);

SELECT '-- filters without scores, the row ids only';
SELECT 'expected', count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['a', 'b']) SETTINGS use_skip_indexes = 0;
SELECT 'bitpacking lazy', count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'lazy';
SELECT 'bitpacking materialize', count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'materialize';
SELECT 'pfor lazy', count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'lazy';
SELECT 'pfor materialize', count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'materialize';

SELECT 'expected', count(), sum(id) FROM tab_bitpacking WHERE hasAnyTokens(s, ['b', 'c', 'u7']) SETTINGS use_skip_indexes = 0;
SELECT 'bitpacking lazy', count(), sum(id) FROM tab_bitpacking WHERE hasAnyTokens(s, ['b', 'c', 'u7']) SETTINGS text_index_posting_list_apply_mode = 'lazy';
SELECT 'bitpacking materialize', count(), sum(id) FROM tab_bitpacking WHERE hasAnyTokens(s, ['b', 'c', 'u7']) SETTINGS text_index_posting_list_apply_mode = 'materialize';
SELECT 'pfor lazy', count(), sum(id) FROM tab_pfor WHERE hasAnyTokens(s, ['b', 'c', 'u7']) SETTINGS text_index_posting_list_apply_mode = 'lazy';
SELECT 'pfor materialize', count(), sum(id) FROM tab_pfor WHERE hasAnyTokens(s, ['b', 'c', 'u7']) SETTINGS text_index_posting_list_apply_mode = 'materialize';

SELECT '-- the weights of the posting lists match the rows';
SELECT count() FROM (SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_bitpacking, idx_s) EXCEPT SELECT * FROM expected_bitpacking);
SELECT count() FROM (SELECT * FROM expected_bitpacking EXCEPT SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_bitpacking, idx_s));
SELECT count() FROM (SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s) EXCEPT SELECT * FROM expected_pfor);
SELECT count() FROM (SELECT * FROM expected_pfor EXCEPT SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s));
SELECT token, count(), sum(weight) FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s) WHERE token IN ('a', 'b', 'c', 'u7') GROUP BY token ORDER BY token;

SELECT '-- after a merge';
SYSTEM START MERGES tab_bitpacking;
SYSTEM START MERGES tab_pfor;
OPTIMIZE TABLE tab_bitpacking FINAL;
OPTIMIZE TABLE tab_pfor FINAL;

SELECT 'bitpacking lazy', count(), sum(id) FROM tab_bitpacking WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'lazy';
SELECT 'pfor materialize', count(), sum(id) FROM tab_pfor WHERE hasAllTokens(s, ['a', 'b']) SETTINGS text_index_posting_list_apply_mode = 'materialize';
SELECT count() FROM (SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_bitpacking, idx_s) EXCEPT SELECT * FROM expected_bitpacking);
SELECT count() FROM (SELECT * FROM expected_bitpacking EXCEPT SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_bitpacking, idx_s));
SELECT count() FROM (SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s) EXCEPT SELECT * FROM expected_pfor);
SELECT count() FROM (SELECT * FROM expected_pfor EXCEPT SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_pfor, idx_s));

DROP VIEW expected_bitpacking;
DROP VIEW expected_pfor;
DROP TABLE tab_bitpacking;
DROP TABLE tab_pfor;
