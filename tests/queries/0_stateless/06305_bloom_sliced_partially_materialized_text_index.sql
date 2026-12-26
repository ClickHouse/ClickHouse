-- Tags: no-random-settings, no-random-merge-tree-settings
-- A text index that is not materialized in every part (after `ALTER ADD INDEX`) must not
-- remove the `bloom_sliced` hint on the same column: the old parts have only `bloom_sliced`.

SET allow_experimental_bloom_sliced_index = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS bloom_sliced_partial_text;

CREATE TABLE bloom_sliced_partial_text
(
    id UInt64,
    s String,
    INDEX bloom_idx s TYPE bloom_sliced(tokenizer = splitByNonAlpha(), bits = 2048, hashes = 4, rows_per_signature = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 10;

INSERT INTO bloom_sliced_partial_text SELECT number, if(number = 42, 'needle present', 'filler line') FROM numbers(100);

ALTER TABLE bloom_sliced_partial_text ADD INDEX text_idx s TYPE text(tokenizer = splitByNonAlpha);

SELECT '-- text index not materialized: bloom_sliced hint kept';
SELECT count() > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_partial_text WHERE hasToken(s, 'needle') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_direct_read_from_bloom_sliced_index = 1)
WHERE explain LIKE '%\_\_bloom\_sliced%';
SELECT id FROM bloom_sliced_partial_text WHERE hasToken(s, 'needle') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_direct_read_from_bloom_sliced_index = 1;

INSERT INTO bloom_sliced_partial_text SELECT number + 100, if(number = 7, 'needle again', 'filler line') FROM numbers(100);
SELECT '-- text index materialized in some parts';
SELECT id FROM bloom_sliced_partial_text WHERE hasToken(s, 'needle') ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_direct_read_from_bloom_sliced_index = 1;

ALTER TABLE bloom_sliced_partial_text MATERIALIZE INDEX text_idx SETTINGS mutations_sync = 2;
SELECT '-- text index fully materialized: text index wins';
SELECT count()
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_partial_text WHERE hasToken(s, 'needle') SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_direct_read_from_bloom_sliced_index = 1)
WHERE explain LIKE '%\_\_bloom\_sliced%';
SELECT id FROM bloom_sliced_partial_text WHERE hasToken(s, 'needle') ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 1, query_plan_direct_read_from_bloom_sliced_index = 1;

DROP TABLE bloom_sliced_partial_text;
