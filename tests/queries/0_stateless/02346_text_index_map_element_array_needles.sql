-- `hasAnyTokens`, `hasAllTokens` and `hasPhrase` with an array of tokens on a map element use the tokenizer and the postprocessor of the
-- `mapValues` text index, as they do with a string.
-- https://github.com/ClickHouse/ClickHouse/issues/147607
-- Random settings limits: query_plan_direct_read_from_text_index=(1, None); query_plan_text_index_add_hint=(1, None)

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_ngrams;
DROP TABLE IF EXISTS tab_low_cardinality;
DROP TABLE IF EXISTS tab_separator;
DROP TABLE IF EXISTS tab_positions;
DROP TABLE IF EXISTS tab_postprocessor;
DROP TABLE IF EXISTS tab_preprocessor;
DROP TABLE IF EXISTS tab_fixed_string;
DROP TABLE IF EXISTS tab_nullable;
DROP TABLE IF EXISTS tab_both;
DROP TABLE IF EXISTS tab_fixed_string_positions;
DROP TABLE IF EXISTS tab_own_index;
DROP TABLE IF EXISTS tab_own_index_separator;
DROP TABLE IF EXISTS tab_own_index_normalized;
DROP TABLE IF EXISTS tab_own_index_other_tokenizer;

SELECT '-- ngrams';
CREATE TABLE tab_ngrams (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = ngrams(3)))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_ngrams VALUES (1, {'k': 'xhellox'}), (2, {'k': 'other'});
SELECT
    hasAllTokens(m['k'], 'hello'),
    hasAllTokens(m['k'], ['hel', 'ell', 'llo']),
    hasAllTokens(m['k'], ['hel', 'ell', 'llo'], 'ngrams(3)'),
    hasPhrase(m['k'], ['hel', 'ell', 'llo']),
    hasPhrase(m['k'], ['hel', 'ell', 'llo'], 'ngrams(3)')
FROM tab_ngrams WHERE id = 1;
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE hasAllTokens(m['k'], ['hel', 'ell', 'llo']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE hasAllTokens(m['k'], ['hel', 'ell', 'llo']) ORDER BY id SETTINGS use_skip_indexes = 0);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE hasAllTokens(m.key_k, ['hel', 'ell', 'llo']) ORDER BY id);

SELECT '-- the index is used';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM tab_ngrams WHERE hasAllTokens(m['k'], ['hel', 'ell', 'llo'])) WHERE explain ILIKE '%Granules: 1/2%' SETTINGS enable_parallel_replicas = 0, use_skip_indexes_on_data_read = 0;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_ngrams WHERE hasAllTokens(m['k'], ['hel', 'ell', 'llo'])) WHERE explain ILIKE '%\_\_text\_index\_%' SETTINGS enable_parallel_replicas = 0;

SELECT '-- LowCardinality';
CREATE TABLE tab_low_cardinality (id UInt32, m Map(String, LowCardinality(String)), INDEX idx mapValues(m) TYPE text(tokenizer = ngrams(3)))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_low_cardinality VALUES (1, {'k': 'xhellox'}), (2, {'k': 'other'});
SELECT groupArray(id) FROM (SELECT id FROM tab_low_cardinality WHERE hasAllTokens(m['k'], ['hel', 'ell', 'llo']) ORDER BY id);

SELECT '-- splitByString';
CREATE TABLE tab_separator (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = splitByString([','])))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_separator VALUES (1, {'k': 'a b,c d'}), (2, {'k': 'c d,a b'}), (3, {'k': 'x'});
SELECT groupArray(id) FROM (SELECT id FROM tab_separator WHERE hasPhrase(m['k'], ['a b', 'c d']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_separator WHERE NOT hasAnyTokens(m['k'], ['a b']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_separator WHERE hasAnyTokens(m['k'], ['a']) ORDER BY id);

SELECT '-- splitByString with positions';
CREATE TABLE tab_positions (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = splitByString([',']), support_phrase_search = 1))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_positions VALUES (1, {'k': 'a b,c d'}), (2, {'k': 'c d,a b'}), (3, {'k': 'x'});
SELECT groupArray(id) FROM (SELECT id FROM tab_positions WHERE hasPhrase(m['k'], ['a b', 'c d']) ORDER BY id);

SELECT '-- postprocessor';
CREATE TABLE tab_postprocessor (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(mapValues(m))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_postprocessor VALUES (1, {'k': 'HELLO WORLD'}), (2, {'k': 'other'});
SELECT groupArray(id) FROM (SELECT id FROM tab_postprocessor WHERE hasAllTokens(m['k'], ['hello']) ORDER BY id);

SELECT '-- preprocessor: neither the value nor the tokens of an array are preprocessed';
CREATE TABLE tab_preprocessor (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = splitByString([',']), preprocessor = lower(mapValues(m))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_preprocessor VALUES (1, {'k': 'Rate Limit,x'}), (2, {'k': 'rate limit,x'});
SELECT groupArray(id) FROM (SELECT id FROM tab_preprocessor WHERE hasAnyTokens(m['k'], ['Rate Limit']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_preprocessor WHERE hasPhrase(m['k'], ['Rate Limit', 'x']) ORDER BY id);

SELECT '-- a missing key reads the default value, which the index does not store';
CREATE TABLE tab_fixed_string (id UInt32, m Map(String, FixedString(3)), INDEX idx mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_fixed_string VALUES (1, {}), (2, {'k': 'abc'});
SELECT groupArray(id) FROM (SELECT id FROM tab_fixed_string WHERE hasAnyTokens(m['k'], [repeat(char(0), 3)]) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_fixed_string WHERE hasAllTokens(m['k'], [repeat(char(0), 3)]) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_fixed_string WHERE hasPhrase(m['k'], [repeat(char(0), 3)]) ORDER BY id);
CREATE TABLE tab_fixed_string_positions (id UInt32, m Map(String, FixedString(3)), INDEX idx mapValues(m) TYPE text(tokenizer = array, support_phrase_search = 1))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_fixed_string_positions VALUES (1, {}), (2, {'k': 'abc'});
SELECT groupArray(id) FROM (SELECT id FROM tab_fixed_string_positions WHERE hasPhrase(m['k'], [repeat(char(0), 3)]) ORDER BY id);

SELECT '-- Nullable';
CREATE TABLE tab_nullable (id UInt32, m Map(String, Nullable(String)), INDEX idx mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_nullable VALUES (1, {'k': 'rate limit'}), (2, {'k': NULL}), (3, {});
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE NOT hasAnyTokens(m['k'], ['rate limit']) ORDER BY id);

SELECT '-- indexes on mapKeys and mapValues';
CREATE TABLE tab_both (id UInt32, m Map(String, String), INDEX ik mapKeys(m) TYPE text(tokenizer = array), INDEX iv mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_both VALUES (1, {'k': 'rate limit'}), (2, {'k': 'other'});
SELECT groupArray(id) FROM (SELECT id FROM tab_both WHERE hasAnyTokens(m['k'], ['rate limit']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_both WHERE hasAnyTokens(m['k'], ['rate limit']) ORDER BY id SETTINGS use_skip_indexes = 0);
SELECT groupArray(id) FROM (SELECT id FROM tab_both WHERE hasAnyTokens(m['k'], ['rate']) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_both WHERE hasAnyTokens(m['k'], ['rate']) ORDER BY id SETTINGS use_skip_indexes = 0);

SELECT '-- an array of tokens is left to an index on the map element itself';
-- A bucketed `Map` turns `m['msg']` into a subcolumn, which an index on `m['msg']` does not match.
SET optimize_functions_to_subcolumns = 0;
CREATE TABLE tab_own_index (id UInt32, m Map(String, String), INDEX idx_msg m['msg'] TYPE text(tokenizer = splitByNonAlpha), INDEX idx_vals mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_own_index VALUES (1, {'msg': 'connection timeout'}), (2, {'msg': 'timeout'}), (3, {'msg': 'ok'});
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index WHERE hasAnyTokens(m['msg'], ['timeout']) ORDER BY id);
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index WHERE hasAnyTokens(m['msg'], ['timeout']) ORDER BY id SETTINGS use_skip_indexes = 0);
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index WHERE hasAllTokens(m['msg'], ['timeout']) ORDER BY id);
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index WHERE hasPhrase(m['msg'], ['connection', 'timeout']) ORDER BY id);

CREATE TABLE tab_own_index_separator (id UInt32, m Map(String, String), INDEX idx_msg m['msg'] TYPE text(tokenizer = splitByString([','])), INDEX idx_vals mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_own_index_separator VALUES (1, {'msg': 'a b,c d'}), (2, {'msg': 'a b'}), (3, {'msg': 'a'});
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index_separator WHERE hasAnyTokens(m['msg'], ['a b']) ORDER BY id);
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index_separator WHERE hasAnyTokens(m['msg'], ['a b']) ORDER BY id SETTINGS use_skip_indexes = 0);
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index_separator WHERE hasPhrase(m['msg'], ['a b', 'c d']) ORDER BY id);

CREATE TABLE tab_own_index_normalized (id UInt32, k String, m Map(String, String), INDEX idx_elem m[if(k = '', 'msg', k)] TYPE text(tokenizer = splitByString([','])), INDEX idx_vals mapValues(m) TYPE text(tokenizer = array))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_own_index_normalized VALUES (1, '', {'msg': 'a b,c d'}), (2, '', {'msg': 'c d'}), (3, '', {'msg': 'a b'});
-- The query is analyzed with `empty(k)` in place of `k = ''`, the index expression is not.
SELECT 'array', groupArray(id) FROM (SELECT id FROM tab_own_index_normalized WHERE hasAnyTokens(m[if(k = '', 'msg', k)], ['a b']) ORDER BY id SETTINGS optimize_empty_string_comparisons = 1);

SELECT '-- an index on the map element that cannot answer the call does not disable the one on mapValues';
CREATE TABLE tab_own_index_other_tokenizer (id UInt32, m Map(String, String), INDEX idx_msg m['msg'] TYPE text(tokenizer = ngrams(3)), INDEX idx_vals mapValues(m) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(mapValues(m))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_own_index_other_tokenizer VALUES (1, {'msg': 'connection TIMEOUT'}), (2, {'msg': 'timeout'}), (3, {'msg': 'ok'});
SELECT groupArray(id) FROM (SELECT id FROM tab_own_index_other_tokenizer WHERE hasToken(m['msg'], 'timeout') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_own_index_other_tokenizer WHERE hasAnyTokens(m['msg'], 'timeout', 'splitByNonAlpha') ORDER BY id);

DROP TABLE tab_ngrams;
DROP TABLE tab_low_cardinality;
DROP TABLE tab_separator;
DROP TABLE tab_positions;
DROP TABLE tab_postprocessor;
DROP TABLE tab_preprocessor;
DROP TABLE tab_fixed_string;
DROP TABLE tab_nullable;
DROP TABLE tab_both;
DROP TABLE tab_fixed_string_positions;
DROP TABLE tab_own_index;
DROP TABLE tab_own_index_separator;
DROP TABLE tab_own_index_normalized;
DROP TABLE tab_own_index_other_tokenizer;
