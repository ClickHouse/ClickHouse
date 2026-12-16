-- Tags: no-parallel-replicas

-- A bare `count()` over `and`, `or` and `not` of exact text-index predicates of one index is answered from the
-- index (`ReadFromTextIndexCount`) and equals the count without the optimization and the count without the index.

SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET max_rows_to_group_by = 0; -- make_distributed_plan rejects a nonzero limit
SET make_distributed_plan = 0;
SET serialize_query_plan = 0;
SET use_query_condition_cache = 0; -- keeps the granules of a repeated filter from being dropped before the optimization runs
SET text_index_posting_list_apply_mode = 'lazy'; -- a predicate tree is counted only with lazy cursors

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    s String,
    t String,
    -- A small block size splits the frequent tokens into many posting segments, which are read by cursors.
    -- Index arguments override the randomized table settings.
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 128),
    INDEX idx_t t TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab;

-- Every token, and many rows without tokens.
INSERT INTO tab SELECT number, arrayStringConcat(arrayFilter(x -> x != '', [if(number % 2 = 0, 'alpha', ''), if(number % 3 = 0, 'beta', ''), if(number % 250 = 7, 'gamma', ''), if(number % 7 = 0, 'delta', '')]), ' '), '' FROM numbers(5000);
-- No `gamma`.
INSERT INTO tab SELECT number, arrayStringConcat(arrayFilter(x -> x != '', [if(number % 4 = 1, 'alpha', ''), if(number % 5 < 2, 'beta', ''), if(number % 5 = 0, 'delta', '')]), ' '), '' FROM numbers(5000, 3000);
-- No tokens at all.
INSERT INTO tab SELECT number, if(number % 2 = 0, '', '-- ,'), '' FROM numbers(8000, 100);
-- Dense posting lists: every row is `alpha beta`.
INSERT INTO tab SELECT number, 'alpha beta', '' FROM numbers(8100, 1000);
-- Several count windows of 65536 rows; `gamma` only in the first and the third one.
INSERT INTO tab SELECT number, arrayStringConcat(arrayFilter(x -> x != '', [if(number % 2 = 1, 'alpha', ''), if(number % 70000 < 100, 'beta', ''), if(number < 100 OR number BETWEEN 140000 AND 140099, 'gamma', ''), if(number % 9 = 0, 'delta', '')]), ' '), '' FROM numbers(150000);

SELECT '-- the counts without the index';
SELECT countIf(hasToken(s, 'alpha') OR hasToken(s, 'beta')), countIf(hasToken(s, 'alpha') AND NOT hasToken(s, 'beta')), countIf(NOT hasToken(s, 'alpha')), countIf((hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta')), countIf(NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta'])), countIf(hasToken(s, 'alpha') AND hasToken(s, 'delta')), countIf(hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha')), countIf(hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta'])), countIf(hasToken(s, 'alpha') OR hasToken(s, 'missing')), countIf(NOT hasToken(s, 'missing')), countIf(hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing'])) FROM tab SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;

SELECT '-- the count is read from the index';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta'])) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta'])) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE NOT hasToken(s, 'missing')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing'])) WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT '-- lazy cursors: optimization on, then off';
SET text_index_posting_list_apply_mode = 'lazy';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta');
SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta']);
SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta']);
SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE NOT hasToken(s, 'missing');
SELECT count() FROM tab WHERE NOT hasToken(s, 'missing') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing']);
SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing']) SETTINGS query_plan_optimize_count_from_text_index = 0;

SELECT '-- lazy cursors, leapfrog intersection';
SET text_index_postings_intersection_algorithm = 'leapfrog';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta');
SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing');
SELECT count() FROM tab WHERE NOT hasToken(s, 'missing');
SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing']);

SELECT '-- lazy cursors, bruteforce intersection';
SET text_index_postings_intersection_algorithm = 'bruteforce';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta');
SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing');
SELECT count() FROM tab WHERE NOT hasToken(s, 'missing');
SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing']);
SET text_index_postings_intersection_algorithm = 'auto';

SELECT '-- materialized postings: a predicate tree is read as before, a single predicate is still counted';
SET text_index_posting_list_apply_mode = 'materialize';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE (hasToken(s, 'alpha') OR hasToken(s, 'gamma')) AND hasToken(s, 'beta');
SELECT count() FROM tab WHERE NOT (hasToken(s, 'alpha') AND NOT (hasToken(s, 'beta') OR hasAnyTokens(s, ['gamma', 'delta']))) OR hasAllTokens(s, ['alpha', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') AND hasToken(s, 'delta');
SELECT count() FROM tab WHERE hasToken(s, 'gamma') AND NOT hasToken(s, 'alpha');
SELECT count() FROM tab WHERE hasAllTokens(s, ['alpha', 'gamma']) OR NOT hasAnyTokens(s, ['beta', 'delta']);
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(s, 'missing');
SELECT count() FROM tab WHERE NOT hasToken(s, 'missing');
SELECT count() FROM tab WHERE hasToken(s, 'missing') OR NOT hasAllTokens(s, ['alpha', 'missing']);
SET text_index_posting_list_apply_mode = 'lazy';

SELECT '-- not counted: predicates of two indexes, or a non-text predicate';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(t, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR hasToken(t, 'alpha');
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR id < 10) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab WHERE hasToken(s, 'alpha') OR id < 10;

DROP TABLE tab;

SELECT 'Nullable column: `or` and `and` are counted, `not` is not, since a text search function is not true on NULL';

CREATE TABLE tab_null
(
    id UInt64,
    s Nullable(String),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 128)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_null SELECT number, multiIf(number % 5 = 0, NULL, number % 2 = 0, 'alpha beta', number % 3 = 0, 'beta', '') FROM numbers(3000);

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') AND hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') AND hasToken(s, 'beta');
SELECT count() FROM tab_null WHERE hasToken(s, 'alpha') AND hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_null WHERE NOT hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_null WHERE hasToken(s, 'beta') AND NOT hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';

DROP TABLE tab_null;

SELECT 'Partially materialized index: the parts without it are read';

CREATE TABLE tab_partial
(
    id UInt64,
    s String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_partial SELECT number, if(number % 2 = 0, 'alpha beta', 'gamma') FROM numbers(1000);
ALTER TABLE tab_partial ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking');
SYSTEM STOP MERGES tab_partial;
INSERT INTO tab_partial SELECT number, if(number % 4 = 0, 'alpha', '') FROM numbers(1000);

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta');
SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_partial WHERE NOT hasToken(s, 'gamma')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_partial WHERE NOT hasToken(s, 'gamma');
SELECT count() FROM tab_partial WHERE NOT hasToken(s, 'gamma') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') OR hasToken(s, 'gamma')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') OR hasToken(s, 'gamma');
SELECT count() FROM tab_partial WHERE hasToken(s, 'alpha') OR hasToken(s, 'gamma') SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab_partial;

SELECT 'Lightweight delete: the deleted rows are not counted';

CREATE TABLE tab_lwd
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_lwd SELECT number, if(number % 2 = 0, 'alpha beta', 'gamma') FROM numbers(1000);
DELETE FROM tab_lwd WHERE id < 100 SETTINGS lightweight_deletes_sync = 2;

SELECT count() FROM tab_lwd WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'gamma');
SELECT count() FROM tab_lwd WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'gamma') SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab_lwd;

SELECT 'Far-apart matches in a large part';

CREATE TABLE tab_sparse
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 128)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

-- 1000000 rows, about 15 count windows. `delta` is in 200 rows, so it has two posting segments; the other tokens are in a few rows.
INSERT INTO tab_sparse SELECT number, multiIf(number IN (10, 900000), 'alpha', number = 300000, 'alpha gamma', number = 500150, 'alpha delta', number IN (20, 600000), 'beta', number = 999999, 'gamma', number BETWEEN 500000 AND 500199, 'delta', '') FROM numbers(1000000);

SELECT countIf(hasToken(s, 'alpha') OR hasToken(s, 'beta')), countIf(hasToken(s, 'alpha') AND hasToken(s, 'gamma')), countIf(NOT hasToken(s, 'alpha')), countIf(hasToken(s, 'alpha') AND NOT hasToken(s, 'delta')), countIf(NOT (hasToken(s, 'alpha') OR hasToken(s, 'beta')) AND (hasToken(s, 'delta') OR hasToken(s, 'gamma'))), countIf(NOT (hasToken(s, 'alpha') OR hasToken(s, 'delta')) OR hasToken(s, 'beta')), countIf(hasAllTokens(s, ['alpha', 'delta']) OR hasAnyTokens(s, ['beta', 'gamma'])) FROM tab_sparse SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'beta')) AND (hasToken(s, 'delta') OR hasToken(s, 'gamma'))) WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND hasToken(s, 'gamma');
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND hasToken(s, 'gamma') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab_sparse WHERE NOT hasToken(s, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'delta');
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'delta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'beta')) AND (hasToken(s, 'delta') OR hasToken(s, 'gamma'));
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'beta')) AND (hasToken(s, 'delta') OR hasToken(s, 'gamma')) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'delta')) OR hasToken(s, 'beta');
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'delta')) OR hasToken(s, 'beta') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_sparse WHERE hasAllTokens(s, ['alpha', 'delta']) OR hasAnyTokens(s, ['beta', 'gamma']);
SELECT count() FROM tab_sparse WHERE hasAllTokens(s, ['alpha', 'delta']) OR hasAnyTokens(s, ['beta', 'gamma']) SETTINGS query_plan_optimize_count_from_text_index = 0;

SET text_index_posting_list_apply_mode = 'materialize';
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') OR hasToken(s, 'beta');
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND hasToken(s, 'gamma');
SELECT count() FROM tab_sparse WHERE NOT hasToken(s, 'alpha');
SELECT count() FROM tab_sparse WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'delta');
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'beta')) AND (hasToken(s, 'delta') OR hasToken(s, 'gamma'));
SELECT count() FROM tab_sparse WHERE NOT (hasToken(s, 'alpha') OR hasToken(s, 'delta')) OR hasToken(s, 'beta');
SELECT count() FROM tab_sparse WHERE hasAllTokens(s, ['alpha', 'delta']) OR hasAnyTokens(s, ['beta', 'gamma']);
SET text_index_posting_list_apply_mode = 'lazy';

DROP TABLE tab_sparse;

SELECT 'A rare token with a common one';

CREATE TABLE tab_common
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', posting_list_block_size = 128)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

-- 300000 rows, about 5 count windows. `normal` is in all rows but 299, `alpha` in two of them, `event` in the other 298.
INSERT INTO tab_common SELECT number, multiIf(number = 70000, 'alpha', number = 250000, 'alpha normal', number % 1000 = 0, 'event', 'normal') FROM numbers(300000);

SELECT countIf(hasToken(s, 'alpha') AND hasToken(s, 'normal')), countIf(hasToken(s, 'normal') AND hasToken(s, 'alpha')), countIf(hasToken(s, 'alpha') AND NOT hasToken(s, 'normal')), countIf(hasToken(s, 'alpha') OR NOT hasToken(s, 'normal')), countIf((hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal'))), countIf(hasToken(s, 'alpha') AND NOT (hasToken(s, 'normal') OR hasToken(s, 'missing'))), countIf(hasAllTokens(s, ['alpha', 'normal']) OR hasToken(s, 'missing')), countIf(NOT (hasToken(s, 'normal') AND NOT hasToken(s, 'alpha'))) FROM tab_common SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') OR NOT hasToken(s, 'normal')) WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal');
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE hasToken(s, 'normal') AND hasToken(s, 'alpha');
SELECT count() FROM tab_common WHERE hasToken(s, 'normal') AND hasToken(s, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal');
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') OR NOT hasToken(s, 'normal');
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') OR NOT hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE (hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal'));
SELECT count() FROM tab_common WHERE (hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal')) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND NOT (hasToken(s, 'normal') OR hasToken(s, 'missing'));
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND NOT (hasToken(s, 'normal') OR hasToken(s, 'missing')) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE hasAllTokens(s, ['alpha', 'normal']) OR hasToken(s, 'missing');
SELECT count() FROM tab_common WHERE hasAllTokens(s, ['alpha', 'normal']) OR hasToken(s, 'missing') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_common WHERE NOT (hasToken(s, 'normal') AND NOT hasToken(s, 'alpha'));
SELECT count() FROM tab_common WHERE NOT (hasToken(s, 'normal') AND NOT hasToken(s, 'alpha')) SETTINGS query_plan_optimize_count_from_text_index = 0;

SET text_index_posting_list_apply_mode = 'materialize';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_common WHERE hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal');
SELECT count() FROM tab_common WHERE hasToken(s, 'alpha') OR NOT hasToken(s, 'normal');
SET text_index_posting_list_apply_mode = 'lazy';

DROP TABLE tab_common;

SELECT 'Uncompressed postings: a predicate tree is read as before, a single predicate is still counted';

CREATE TABLE tab_uncompressed
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'none')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_uncompressed SELECT number, if(number % 3 = 0, 'alpha', 'normal') FROM numbers(1000);

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_uncompressed WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM (EXPLAIN SELECT count() FROM tab_uncompressed WHERE hasToken(s, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab_uncompressed WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal');
SELECT count() FROM tab_uncompressed WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab_uncompressed;

SELECT 'A part with uncompressed postings under a compressed index: its lists are read window by window';

CREATE TABLE tab_old_codec
(
    id UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_block_size = 128)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0, text_index_posting_list_codec = 'none';

-- The same rows as `tab_common`, written without a codec; the index then switches to a codec, the part keeps its postings.
INSERT INTO tab_old_codec SELECT number, multiIf(number = 70000, 'alpha', number = 250000, 'alpha normal', number % 1000 = 0, 'event', 'normal') FROM numbers(300000);
OPTIMIZE TABLE tab_old_codec FINAL;
ALTER TABLE tab_old_codec MODIFY SETTING text_index_posting_list_codec = 'bitpacking';

SELECT countIf(hasToken(s, 'alpha') AND hasToken(s, 'normal')), countIf(NOT hasToken(s, 'normal')), countIf(hasToken(s, 'alpha') AND NOT hasToken(s, 'normal')), countIf((hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal'))) FROM tab_old_codec SETTINGS query_plan_direct_read_from_text_index = 0, use_skip_indexes = 0;

SELECT count() FROM (EXPLAIN SELECT count() FROM tab_old_codec WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal')) WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab_old_codec WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal');
SELECT count() FROM tab_old_codec WHERE hasToken(s, 'alpha') AND hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_old_codec WHERE NOT hasToken(s, 'normal');
SELECT count() FROM tab_old_codec WHERE NOT hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_old_codec WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal');
SELECT count() FROM tab_old_codec WHERE hasToken(s, 'alpha') AND NOT hasToken(s, 'normal') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab_old_codec WHERE (hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal'));
SELECT count() FROM tab_old_codec WHERE (hasToken(s, 'alpha') AND hasToken(s, 'normal')) OR (hasToken(s, 'event') AND NOT hasToken(s, 'normal')) SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab_old_codec;
