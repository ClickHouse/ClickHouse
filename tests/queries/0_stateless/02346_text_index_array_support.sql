-- Tags: no-parallel-replicas, no-azure-blob-storage
-- Tests that text indexes can be build on and used with Array columns.
SET explain_query_plan_default = 'legacy';

SET query_plan_optimize_count_from_text_index = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    arr Array(String),
    arr_fixed Array(FixedString(3)),
    INDEX array_idx(arr) TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX array_fixed_idx(arr_fixed) TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree()
ORDER BY (id)
SETTINGS index_granularity = 1, text_index_posting_list_block_size = 10000;

INSERT INTO tab SELECT number, ['abc'], ['abc'] FROM numbers(512);
INSERT INTO tab SELECT number, ['foo'], ['foo'] FROM numbers(512);
INSERT INTO tab SELECT number, ['bar'], ['bar'] FROM numbers(512);
INSERT INTO tab SELECT number, ['foo', 'bar'], ['foo', 'bar'] FROM numbers(512);
INSERT INTO tab SELECT number, ['foo', 'baz'], ['foo', 'baz'] FROM numbers(512);
INSERT INTO tab SELECT number, ['bar', 'baz'], ['bar', 'baz'] FROM numbers(512);

SELECT 'has support';

SELECT '-- with String';
SELECT count() FROM tab WHERE has(arr, 'foo');
SELECT count() FROM tab WHERE has(arr, 'bar');
SELECT count() FROM tab WHERE has(arr, 'baz');
SELECT count() FROM tab WHERE has(arr, 'def');

SELECT '-- with FixedString';
SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('foo', 3));
SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('bar', 3));
SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('baz', 3));
SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('def', 3));

SELECT '-- Check that the text index actually gets used (String)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr, 'abc')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr, 'baz')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr, 'foo')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr, 'bar')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr, 'def')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- Check that the text index actually gets used (FixedString)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('abc', 3))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('baz', 3))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('foo', 3))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('bar', 3))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(arr_fixed, toFixedString('def', 3))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT 'hasAnyTokens support';

SELECT '-- with String';
SELECT count() FROM tab WHERE hasAnyTokens(arr, 'foo');
SELECT count() FROM tab WHERE hasAnyTokens(arr, 'bar');
SELECT count() FROM tab WHERE hasAnyTokens(arr, 'foo bar');

SELECT '-- with FixedString';
SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'foo');
SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'bar');
SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'foo bar');

SELECT '-- Check that the text index actually gets used (String)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr, 'abc')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr, 'baz')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr, 'foo')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 2560 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr, 'foo bar')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr, 'def')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- Check that the text index actually gets used (FixedString)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'abc')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'baz')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'foo')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 2560 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'foo bar')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokens(arr_fixed, 'def')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT 'hasAllTokens support';

SELECT '-- with String';
SELECT count() FROM tab WHERE hasAllTokens(arr, 'foo');
SELECT count() FROM tab WHERE hasAllTokens(arr, 'bar');
SELECT count() FROM tab WHERE hasAllTokens(arr, 'foo bar');

SELECT '-- with FixedString';
SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'foo');
SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'bar');
SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'foo bar');

SELECT '-- Check that the text index actually gets used (String)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr, 'abc')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr, 'baz')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr, 'foo')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr, 'foo bar')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr, 'def')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- Check that the text index actually gets used (FixedString)';

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'abc')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1024 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'baz')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 1536 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'foo')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value exists only in 512 granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'foo bar')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

SELECT '-- -- value does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAllTokens(arr_fixed, 'def')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Granules:%' LIMIT 1, 2;

DROP TABLE tab;
