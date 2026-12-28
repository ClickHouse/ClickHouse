-- Tags: no-random-settings, no-random-merge-tree-settings
-- A `text` index covers more than its exact expression: `mapValues(m)` covers `m['key']`, `JSONAllValues(j)` covers `j.s`,
-- and expressions are normalized. When it rewrites `hasToken` and `hasAllTokens` to its tokenizer, a `bloom_sliced`
-- index over the same source column must not prune the rows that match under it.

SET allow_experimental_bloom_sliced_index = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS bloom_sliced_text_map;
CREATE TABLE bloom_sliced_text_map
(
    m Map(String, String),
    INDEX txt mapValues(m) TYPE text(tokenizer = ngrams(3)),
    INDEX bs m['key'] TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bloom_sliced_text_map VALUES ({'key': 'foobar'});

SELECT 'map';
SELECT count() FROM bloom_sliced_text_map WHERE hasAllTokens(m['key'], 'foo');
SELECT count() FROM bloom_sliced_text_map PREWHERE hasAllTokens(m['key'], 'foo');
SELECT count() FROM bloom_sliced_text_map WHERE hasAllTokens(m['key'], 'foo') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT count() FROM bloom_sliced_text_map WHERE hasAllTokens(m['key'], 'foo') SETTINGS ignore_data_skipping_indices = 'bs';
DROP TABLE bloom_sliced_text_map;

DROP TABLE IF EXISTS bloom_sliced_text_json;
CREATE TABLE bloom_sliced_text_json
(
    j JSON(s String),
    INDEX txt JSONAllValues(j) TYPE text(tokenizer = ngrams(3)),
    INDEX bs j.s TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bloom_sliced_text_json VALUES ('{"s": "foobar"}');

SELECT 'json';
SELECT count() FROM bloom_sliced_text_json WHERE hasAllTokens(j.s, 'foo');
SELECT count() FROM bloom_sliced_text_json PREWHERE hasAllTokens(j.s, 'foo');
SELECT count() FROM bloom_sliced_text_json WHERE hasAllTokens(j.s, 'foo') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT count() FROM bloom_sliced_text_json WHERE hasAllTokens(j.s, 'foo') SETTINGS ignore_data_skipping_indices = 'bs';
DROP TABLE bloom_sliced_text_json;

DROP TABLE IF EXISTS bloom_sliced_text_normalized;
CREATE TABLE bloom_sliced_text_normalized
(
    s String,
    INDEX txt if(empty(s), 'bar', s) TYPE text(tokenizer = ngrams(3)),
    INDEX bs if(s = '', 'bar', s) TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bloom_sliced_text_normalized VALUES ('foobar');

SELECT 'normalized expression';
SELECT count() FROM bloom_sliced_text_normalized WHERE hasAllTokens(if(s = '', 'bar', s), 'foo');
SELECT count() FROM bloom_sliced_text_normalized PREWHERE hasAllTokens(if(s = '', 'bar', s), 'foo');
SELECT count() FROM bloom_sliced_text_normalized WHERE hasAllTokens(if(s = '', 'bar', s), 'foo') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT count() FROM bloom_sliced_text_normalized WHERE hasAllTokens(if(s = '', 'bar', s), 'foo') SETTINGS ignore_data_skipping_indices = 'bs';
DROP TABLE bloom_sliced_text_normalized;
