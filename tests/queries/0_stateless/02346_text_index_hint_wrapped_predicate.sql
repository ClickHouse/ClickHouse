-- A text index also answers the search function inside `materialize` or a same-type `CAST`. If the answer is only a hint, the
-- predicate kept next to the hint must still use the tokenizer and preprocessor of the index.
-- https://github.com/ClickHouse/ClickHouse/issues/147018
-- Random settings limits: query_plan_direct_read_from_text_index=(1, None); query_plan_text_index_add_hint=(1, None)

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_ngrams;
DROP TABLE IF EXISTS tab_lower;
DROP TABLE IF EXISTS tab_nullable;
DROP TABLE IF EXISTS tab_map_values;
DROP TABLE IF EXISTS tab_map_keys;
DROP TABLE IF EXISTS tab_partial;
DROP TABLE IF EXISTS tab_alias;

SELECT '-- tokenizer';
CREATE TABLE tab_ngrams (id UInt32, s String, INDEX idx s TYPE text(tokenizer = ngrams(3))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_ngrams VALUES (1, 'hello50 world50'), (2, 'hello51 world51');
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE hasPhrase(s, 'ello50 wor') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE CAST(hasPhrase(s, 'ello50 wor') AS UInt8) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE NOT hasPhrase(s, 'ello50 wor') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE NOT materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE materialize(CAST(hasPhrase(s, 'ello50 wor') AS UInt8)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams WHERE materialize(hasPhrase(s, 'ello50 wor')) OR id = 5 ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_ngrams PREWHERE materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);

SELECT '-- the hint is used';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_ngrams WHERE hasPhrase(s, 'ello50 wor')) WHERE explain ILIKE '%\_\_text\_index\_%' SETTINGS enable_parallel_replicas = 0;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id FROM tab_ngrams WHERE materialize(hasPhrase(s, 'ello50 wor'))) WHERE explain ILIKE '%\_\_text\_index\_%' SETTINGS enable_parallel_replicas = 0;

SELECT '-- preprocessor';
CREATE TABLE tab_lower (id UInt32, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_lower VALUES (1, 'Hello World'), (2, 'foo');
SELECT groupArray(id) FROM (SELECT id FROM tab_lower WHERE hasPhrase(s, 'HELLO WORLD') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_lower WHERE materialize(hasPhrase(s, 'HELLO WORLD')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_lower WHERE CAST(hasPhrase(s, 'HELLO WORLD') AS UInt8) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_lower WHERE NOT materialize(hasPhrase(s, 'HELLO WORLD')) ORDER BY id);

SELECT '-- Nullable';
CREATE TABLE tab_nullable (id UInt32, s Nullable(String), INDEX idx s TYPE text(tokenizer = ngrams(3))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_nullable VALUES (1, 'hello50 world50'), (2, 'hello51 world51'), (3, NULL);
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE hasPhrase(s, 'ello50 wor') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE CAST(hasPhrase(s, 'ello50 wor') AS Nullable(UInt8)) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE NOT materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_nullable WHERE isNull(materialize(hasPhrase(s, 'ello50 wor'))) ORDER BY id);

SELECT '-- mapValues';
CREATE TABLE tab_map_values (id UInt32, m Map(String, String), INDEX idx mapValues(m) TYPE text(tokenizer = ngrams(3))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_map_values VALUES (1, {'a': 'hello50 world50'}), (2, {'a': 'hello51 world51'});
SELECT groupArray(id) FROM (SELECT id FROM tab_map_values WHERE hasAllTokens(m['a'], 'ello50') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_map_values WHERE materialize(hasAllTokens(m['a'], 'ello50')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_map_values WHERE CAST(hasAllTokens(m['a'], 'ello50') AS UInt8) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_map_values WHERE NOT materialize(hasAllTokens(m['a'], 'ello50')) ORDER BY id);

SELECT '-- mapKeys: the index does not change the search in the value';
CREATE TABLE tab_map_keys (id UInt32, m Map(String, String), INDEX idx mapKeys(m) TYPE text(tokenizer = array)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_map_keys VALUES (1, {'a': 'hello world'}), (2, {'a': 'foo'});
SELECT groupArray(id) FROM (SELECT id FROM tab_map_keys WHERE hasAnyTokens(m['a'], 'hello') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_map_keys WHERE materialize(hasAnyTokens(m['a'], 'hello')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_map_keys WHERE toUInt8(hasAnyTokens(m['a'], 'hello')) ORDER BY id);

SELECT '-- one part without the index';
CREATE TABLE tab_partial (id UInt32, s String) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES tab_partial;
INSERT INTO tab_partial VALUES (1, 'hello50 world50');
ALTER TABLE tab_partial ADD INDEX idx s TYPE text(tokenizer = ngrams(3));
INSERT INTO tab_partial VALUES (2, 'hello50 world50'), (3, 'hello51 world51');
SELECT groupArray(id) FROM (SELECT id FROM tab_partial WHERE hasPhrase(s, 'ello50 wor') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_partial WHERE materialize(hasPhrase(s, 'ello50 wor')) ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_partial WHERE hasAllTokens(s, 'ello50') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM tab_partial WHERE materialize(hasAllTokens(s, 'ello50')) ORDER BY id);

SELECT '-- a search inside the expression of another index: the wrapper does not change the result';
CREATE TABLE tab_alias (id UInt32, s String, a String ALIAS if(hasToken(s, 'FOO'), 'yes sir', 'no sir'),
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)),
    INDEX idx_a a TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(a))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_alias (id, s) VALUES (1, 'foo');
SELECT (SELECT count() FROM tab_alias WHERE materialize(hasPhrase(a, 'NO SIR'))) = (SELECT count() FROM tab_alias WHERE hasPhrase(a, 'NO SIR'));

DROP TABLE tab_ngrams;
DROP TABLE tab_lower;
DROP TABLE tab_nullable;
DROP TABLE tab_map_values;
DROP TABLE tab_map_keys;
DROP TABLE tab_partial;
DROP TABLE tab_alias;
