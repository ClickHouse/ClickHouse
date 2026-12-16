-- Tags: no-random-settings, no-random-merge-tree-settings
-- Every conjunct with a `bloom_sliced` hint gets its own hint column: several conjuncts on the same
-- indexed column, and `WHERE` conjuncts in addition to a `PREWHERE` hint.

SET allow_experimental_bloom_sliced_index = 1;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS bloom_sliced_multiple_hints;

CREATE TABLE bloom_sliced_multiple_hints
(
    id UInt64,
    a String,
    b String,
    INDEX ia a TYPE bloom_sliced(tokenizer = splitByNonAlpha(), bits = 2048, hashes = 4, rows_per_signature = 1) GRANULARITY 1,
    INDEX ib b TYPE bloom_sliced(tokenizer = splitByNonAlpha(), bits = 2048, hashes = 4, rows_per_signature = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 10;

INSERT INTO bloom_sliced_multiple_hints
SELECT number,
    multiIf(number % 17 = 0, 'alpha api', number % 19 = 0, 'alpha web', number % 23 = 0, 'beta api', 'filler'),
    if(number % 13 = 0, 'api', 'web')
FROM numbers(300);

SELECT '-- two conjuncts on the same column: both hints, in any order';
SELECT countMatches(explain, '__bloom_sliced_ia_')
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_multiple_hints WHERE hasToken(a, 'alpha') AND hasToken(a, 'api')
    SETTINGS force_data_skipping_indices = 'ia', query_plan_direct_read_from_bloom_sliced_index = 1)
WHERE explain LIKE '%Prewhere filter column:%';
SELECT countMatches(explain, '__bloom_sliced_ia_')
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_multiple_hints WHERE hasToken(a, 'api') AND hasToken(a, 'alpha')
    SETTINGS force_data_skipping_indices = 'ia', query_plan_direct_read_from_bloom_sliced_index = 1)
WHERE explain LIKE '%Prewhere filter column:%';

SELECT '-- PREWHERE hint on one column, WHERE hint on another: both hints';
SELECT countMatches(explain, '__bloom_sliced_ia_'), countMatches(explain, '__bloom_sliced_ib_')
FROM (EXPLAIN actions = 1 SELECT count() FROM bloom_sliced_multiple_hints PREWHERE hasToken(a, 'alpha') WHERE hasToken(b, 'api')
    SETTINGS force_data_skipping_indices = 'ia,ib', query_plan_direct_read_from_bloom_sliced_index = 1)
WHERE explain LIKE '%Prewhere filter column:%';

SELECT '-- results';
SELECT count() FROM bloom_sliced_multiple_hints WHERE hasToken(a, 'alpha') AND hasToken(a, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 1;
SELECT count() FROM bloom_sliced_multiple_hints WHERE hasToken(a, 'alpha') AND hasToken(a, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT count() FROM bloom_sliced_multiple_hints PREWHERE hasToken(a, 'alpha') WHERE hasToken(b, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 1;
SELECT count() FROM bloom_sliced_multiple_hints PREWHERE hasToken(a, 'alpha') WHERE hasToken(b, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;

SELECT '-- the same predicate in PREWHERE and WHERE is read once';
SELECT count() FROM bloom_sliced_multiple_hints PREWHERE hasToken(a, 'alpha') WHERE hasToken(a, 'alpha') AND hasToken(b, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 1;
SELECT count() FROM bloom_sliced_multiple_hints PREWHERE hasToken(a, 'alpha') WHERE hasToken(a, 'alpha') AND hasToken(b, 'api') SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;

DROP TABLE bloom_sliced_multiple_hints;
