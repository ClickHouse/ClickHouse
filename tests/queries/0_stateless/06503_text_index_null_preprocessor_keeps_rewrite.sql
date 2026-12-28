-- A text index whose preprocessor makes values NULL has no tokens for them, so it cannot answer a text-search function over
-- a map element or a JSON path, which is not preprocessed. The function must still use the tokenizer and the postprocessor
-- of the index, as with any other preprocessor.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_map;
DROP TABLE IF EXISTS tab_map_postprocessor;
DROP TABLE IF EXISTS tab_json;

CREATE TABLE tab_map (id UInt32, m Map(String, String),
    INDEX idx mapValues(m) TYPE text(tokenizer = ngrams(3), preprocessor = nullIf(mapValues(m), 'xhellox')))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_map VALUES (1, map('k', 'xhellox')), (2, map('k', 'xworldx')), (3, map());

SELECT 'Map element, the tokenizer of the index';
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAnyTokens(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAllTokens(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasPhrase(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAllTokens(m['k'], 'world') ORDER BY id))
SETTINGS use_skip_indexes = 1;
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAnyTokens(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAllTokens(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasPhrase(m['k'], 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map WHERE hasAllTokens(m['k'], 'world') ORDER BY id))
SETTINGS use_skip_indexes = 0;

CREATE TABLE tab_map_postprocessor (id UInt32, m Map(String, String),
    INDEX idx mapValues(m) TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(mapValues(m), 'Hello World'), postprocessor = lower(mapValues(m))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_map_postprocessor VALUES (1, map('k', 'Hello World')), (2, map('k', 'Foo'));

SELECT 'Map element, the postprocessor of the index';
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasToken(m['k'], 'WORLD') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasAnyTokens(m['k'], 'WORLD') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasToken(m['k'], 'FOO') ORDER BY id))
SETTINGS use_skip_indexes = 1;
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasToken(m['k'], 'WORLD') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasAnyTokens(m['k'], 'WORLD') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_map_postprocessor WHERE hasToken(m['k'], 'FOO') ORDER BY id))
SETTINGS use_skip_indexes = 0;

CREATE TABLE tab_json (id UInt32, j JSON,
    INDEX idx JSONAllValues(j) TYPE text(tokenizer = ngrams(3), preprocessor = nullIf(JSONAllValues(j), 'xhellox')))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_json VALUES (1, '{"a":"xhellox"}'), (2, '{"a":"xworldx"}');

SELECT 'JSON path';
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_json WHERE hasAnyTokens(j.a::String, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_json WHERE hasAllTokens(j.a::String, 'world') ORDER BY id))
SETTINGS use_skip_indexes = 1;
SELECT
    (SELECT groupArray(id) FROM (SELECT id FROM tab_json WHERE hasAnyTokens(j.a::String, 'hello') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab_json WHERE hasAllTokens(j.a::String, 'world') ORDER BY id))
SETTINGS use_skip_indexes = 0;

DROP TABLE tab_map;
DROP TABLE tab_map_postprocessor;
DROP TABLE tab_json;
