-- Tags: no-random-settings, no-random-merge-tree-settings
-- A text index on one column does not prevent the `bloom_sliced` hint on another column:
-- the text direct read and the hint are independent conjunctive pre-filters of the same read.

SET allow_experimental_bloom_sliced_index = 1;
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_direct_read_from_bloom_sliced_index = 1;

DROP TABLE IF EXISTS bloom_sliced_text_other_column;

CREATE TABLE bloom_sliced_text_other_column
(
    id UInt64,
    msg String,
    service String,
    INDEX text_idx msg TYPE text(tokenizer = splitByNonAlpha),
    INDEX bloom_idx service TYPE bloom_sliced(tokenizer = splitByNonAlpha(), bits = 2048, hashes = 4, rows_per_signature = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 10;

INSERT INTO bloom_sliced_text_other_column
SELECT number, if(number % 7 = 0, 'error happened', 'all good'), if(number % 3 = 0, 'api gateway', 'web frontend') FROM numbers(200);

SELECT '-- results';
SELECT count() FROM bloom_sliced_text_other_column WHERE hasToken(msg, 'error') AND hasToken(service, 'api');
SELECT count() FROM bloom_sliced_text_other_column WHERE hasToken(msg, 'error') AND hasToken(service, 'api')
SETTINGS query_plan_direct_read_from_text_index = 0, query_plan_direct_read_from_bloom_sliced_index = 0, use_skip_indexes = 0;
SELECT sum(id) FROM bloom_sliced_text_other_column PREWHERE hasToken(service, 'api') WHERE hasToken(msg, 'error');

SELECT '-- both the text index virtual column and the bloom_sliced hint are used';
SELECT count() > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_text_other_column WHERE hasToken(msg, 'error') AND hasToken(service, 'api'))
WHERE explain LIKE '%\_\_text\_index%';
SELECT count() > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_text_other_column WHERE hasToken(msg, 'error') AND hasToken(service, 'api'))
WHERE explain LIKE '%\_\_bloom\_sliced%';

DROP TABLE bloom_sliced_text_other_column;
