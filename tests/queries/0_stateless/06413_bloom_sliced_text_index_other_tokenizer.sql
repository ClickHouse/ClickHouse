-- Tags: no-random-settings, no-random-merge-tree-settings
-- A `text` index on the same column makes `hasToken` and `hasAllTokens` use its tokenizer and preprocessor.
-- A `bloom_sliced` index with other ones must not prune the rows that match under them.

SET allow_experimental_bloom_sliced_index = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS bloom_sliced_text_ngrams;
CREATE TABLE bloom_sliced_text_ngrams
(
    s String,
    INDEX txt s TYPE text(tokenizer = ngrams(3)),
    INDEX bs s TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bloom_sliced_text_ngrams VALUES ('foobar');

SELECT 'ngrams text index';
SELECT count() FROM bloom_sliced_text_ngrams WHERE hasAllTokens(s, 'foo');
SELECT count() FROM bloom_sliced_text_ngrams PREWHERE hasAllTokens(s, 'foo');
SELECT count() FROM bloom_sliced_text_ngrams WHERE hasAllTokens(s, 'foo') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT count() FROM bloom_sliced_text_ngrams WHERE hasAllTokens(s, 'foo') SETTINGS ignore_data_skipping_indices = 'bs';
DROP TABLE bloom_sliced_text_ngrams;

DROP TABLE IF EXISTS bloom_sliced_text_lower;
CREATE TABLE bloom_sliced_text_lower
(
    s String,
    INDEX txt s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)),
    INDEX bs s TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bloom_sliced_text_lower VALUES ('FOO bar');

SELECT 'text index with a preprocessor';
SELECT count() FROM bloom_sliced_text_lower WHERE hasToken(s, 'foo');
SELECT count() FROM bloom_sliced_text_lower PREWHERE hasToken(s, 'foo');
SELECT count() FROM bloom_sliced_text_lower WHERE hasAllTokens(s, 'foo');
SELECT count() FROM bloom_sliced_text_lower PREWHERE hasAllTokens(s, 'foo');
SELECT count() FROM bloom_sliced_text_lower WHERE hasToken(s, 'foo') SETTINGS ignore_data_skipping_indices = 'bs';
DROP TABLE bloom_sliced_text_lower;
