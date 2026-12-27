-- Partition pruning must not drop a partition whose rows match a text-search function evaluated with the text index tokenizer, preprocessor and postprocessor.

DROP TABLE IF EXISTS tab_part;
DROP TABLE IF EXISTS tab_part_ngrams;
DROP TABLE IF EXISTS tab_part_nullable;
DROP TABLE IF EXISTS tab_part_key;
DROP TABLE IF EXISTS tab_part_json;
DROP TABLE IF EXISTS tab_part_json_sibling;
DROP TABLE IF EXISTS tab_part_date;

CREATE TABLE tab_part (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY s ORDER BY id;
INSERT INTO tab_part VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'select_rows', id FROM tab_part WHERE toString(hasAnyTokens(s, 'hello')) = '1';
SELECT 'hasToken', count() FROM tab_part WHERE id > 0 AND toString(hasToken(s, 'hello')) = '1';
SELECT 'hasAllTokens', count() FROM tab_part WHERE id > 0 AND toString(hasAllTokens(s, 'hello')) = '1';
SELECT 'hasPhrase', count() FROM tab_part WHERE id > 0 AND toString(hasPhrase(s, 'hello world')) = '1';
SELECT 'gt', count() FROM tab_part WHERE id > 0 AND hasAnyTokens(s, 'hello') > 0;
SELECT 'toUInt8', count() FROM tab_part WHERE id > 0 AND toUInt8(hasAnyTokens(s, 'hello')) = 1;
SELECT 'alias', count() FROM tab_part WHERE id > 0 AND toString(hasAnyToken(s, 'hello')) = '1';
SELECT 'fuzzer', count() FROM tab_part WHERE hasToken(s, 'world') AND toString(hasAnyTokens(s, 'hello')) = '1';
SELECT 'noopt', count() FROM tab_part WHERE id > 0 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS query_plan_enable_optimizations = 0;
SELECT 'folding', count() FROM tab_part WHERE id > 0 AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS use_constant_folding_in_index_analysis = 1;

CREATE TABLE tab_part_ngrams (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = ngrams(3))) ENGINE = MergeTree PARTITION BY s ORDER BY id;
INSERT INTO tab_part_ngrams VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'ngrams', count() FROM tab_part_ngrams WHERE id > 0 AND toString(hasAnyTokens(s, 'ell')) = '1';

CREATE TABLE tab_part_nullable (id UInt64, s Nullable(String), INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY s ORDER BY id SETTINGS allow_nullable_key = 1;
INSERT INTO tab_part_nullable VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'nullable_fuzzer', count() FROM tab_part_nullable WHERE hasToken(s, 'world') AND toString(hasAnyTokens(s, 'hello')) = '1';

CREATE TABLE tab_part_key (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY hasAnyTokens(s, 'hello') ORDER BY id;
INSERT INTO tab_part_key VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'key_expr', count() FROM tab_part_key WHERE id > 0 AND hasAnyTokens(s, 'hello');
SELECT 'folding_key_expr', count() FROM tab_part_key WHERE id > 0 AND hasAnyTokens(s, 'hello') SETTINGS use_constant_folding_in_index_analysis = 1;

CREATE TABLE tab_part_json (id UInt64, j JSON(s String), INDEX idx(JSONAllValues(j)) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(JSONAllValues(j)))) ENGINE = MergeTree PARTITION BY j.s ORDER BY id;
INSERT INTO tab_part_json VALUES (1, '{"s":"xyz"}'), (2, '{"s":"Hello world"}'), (3, '{"s":"foo"}');
SELECT 'json_subcolumn', id FROM tab_part_json WHERE toString(hasAnyTokens(j.s, 'hello')) = '1';
SELECT 'json_subcolumn_noopt', id FROM tab_part_json WHERE toString(hasAnyTokens(j.s, 'hello')) = '1' SETTINGS query_plan_enable_optimizations = 0;

-- Partition pruning is kept for a key that reads no text-indexed column, and for a query without a text-search function.
CREATE TABLE tab_part_date (d Date, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY d ORDER BY tuple();
INSERT INTO tab_part_date VALUES ('2024-01-01', 'xyz'), ('2024-01-02', 'Hello world'), ('2024-01-03', 'foo');
SELECT 'date_pruned', count() FROM tab_part_date WHERE d = '2024-01-02' AND toString(hasAnyTokens(s, 'hello')) = '1' SETTINGS force_index_by_date = 1;
SELECT 'plain_pruned', count() FROM tab_part WHERE s = 'Hello world' SETTINGS force_index_by_date = 1;
CREATE TABLE tab_part_json_sibling (id UInt64, j JSON(a String, b String), INDEX idx(j.a) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(j.a))) ENGINE = MergeTree PARTITION BY j.b ORDER BY id;
INSERT INTO tab_part_json_sibling VALUES (1, '{"a":"Hello world","b":"x"}'), (2, '{"a":"Hello world","b":"y"}');
SELECT 'json_sibling_pruned', count() FROM tab_part_json_sibling WHERE j.b = 'x' AND toString(hasAnyTokens(j.a, 'hello')) = '1' SETTINGS force_index_by_date = 1;

DROP TABLE tab_part;
DROP TABLE tab_part_ngrams;
DROP TABLE tab_part_nullable;
DROP TABLE tab_part_key;
DROP TABLE tab_part_json;
DROP TABLE tab_part_json_sibling;
DROP TABLE tab_part_date;
