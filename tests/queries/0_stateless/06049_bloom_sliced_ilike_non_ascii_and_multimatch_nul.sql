-- Tags: no-fasttest, use-vectorscan, no-random-settings, no-random-merge-tree-settings
-- The `bloom_sliced` index must not prune granules that `ilike` matches through UTF-8 case folding,
-- nor granules that `multiMatchAny` matches with a pattern truncated by vectorscan at the first NUL.
SET allow_experimental_bloom_sliced_index = 1;

DROP TABLE IF EXISTS t_bloom_sliced_ilike;
CREATE TABLE t_bloom_sliced_ilike
(
    id UInt64,
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = lower(s), bits = 4096, hashes = 4, rows_per_signature = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1;

INSERT INTO t_bloom_sliced_ilike VALUES (1, 'äbc'), (2, 'xyz'), (3, 'Kab');

SELECT '-- non-ASCII ilike needle';
SELECT count() FROM t_bloom_sliced_ilike WHERE s ILIKE '%ÄBC%' SETTINGS query_plan_direct_read_from_bloom_sliced_index = 1;
SELECT count() FROM t_bloom_sliced_ilike WHERE s ILIKE '%ÄBC%' SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;
SELECT '-- plain ASCII ilike needle still uses the index';
SELECT count() FROM t_bloom_sliced_ilike WHERE s ILIKE '%XYZ%' SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE t_bloom_sliced_ilike;

DROP TABLE IF EXISTS t_bloom_sliced_nul;
CREATE TABLE t_bloom_sliced_nul
(
    id UInt64,
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), bits = 4096, hashes = 4, rows_per_signature = 1) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 1;

INSERT INTO t_bloom_sliced_nul VALUES (1, 'abc'), (2, 'xyz');

SELECT '-- multiMatchAny pattern with NUL';
SELECT count() FROM t_bloom_sliced_nul WHERE multiMatchAny(s, [concat('abc', char(0), 'qqqqq')]) SETTINGS query_plan_direct_read_from_bloom_sliced_index = 1;
SELECT count() FROM t_bloom_sliced_nul WHERE multiMatchAny(s, [concat('abc', char(0), 'qqqqq')]) SETTINGS query_plan_direct_read_from_bloom_sliced_index = 0;

DROP TABLE t_bloom_sliced_nul;
