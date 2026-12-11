-- Tags: no-parallel-replicas
-- The functions must give the same result with and without the text index for a chain of tupleElement read as a
-- nested subcolumn and for map elements of an Enum key. Split out of 02346_text_index_function_hasTokenPrefixLikeMatch_index_variants.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET optimize_functions_to_subcolumns = 1;
SET enable_nullable_tuple_type = 1;

DROP TABLE IF EXISTS tab;

-- A chain of tupleElement reads the nested subcolumn, e.g. t.n.k for tupleElement(tupleElement(t, 'n'), 'k') or t.1.1.
-- The columns are optimize_functions_to_subcolumns = 0/1 by use_skip_indexes = 0/1, all equal to the 'array' full scan.
CREATE TABLE tab_sub
(
    id UInt32,
    t Tuple(n Tuple(k String)),
    INDEX idx_t(t.n.k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_chain
(
    id UInt32,
    t Tuple(n Tuple(k String)),
    INDEX idx_t(tupleElement(tupleElement(t, 'n'), 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_sub_merge AS tab_sub ENGINE = Merge(currentDatabase(), '^tab_sub$');
CREATE TABLE tab_chain_merge AS tab_chain ENGINE = Merge(currentDatabase(), '^tab_chain$');

INSERT INTO tab_sub SELECT number, tuple(tuple(if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);
INSERT INTO tab_chain SELECT * FROM tab_sub;

SELECT 'nested full scan', countIf(hasTokenPrefix(t.n.k, 'env:prod', 'array')), countIf(hasTokenLike(t.n.k, 'env:prod-%', 'array')), countIf(hasTokenMatch(t.n.k, '^env:prod-(eu|us)$', 'array')) FROM tab_sub;
SELECT 'nested sub index table tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.n.k hasTokenPrefix',
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.n.k hasTokenLike',
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.n.k hasTokenMatch',
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table tupleElement(t.n, k) hasTokenPrefix',
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table tupleElement(t.n, k) hasTokenLike',
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table tupleElement(t.n, k) hasTokenMatch',
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.1.1 hasTokenPrefix',
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.1.1 hasTokenLike',
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index table t.1.1 hasTokenMatch',
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.n.k hasTokenPrefix',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.n.k hasTokenLike',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.n.k hasTokenMatch',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(t.n, k) hasTokenPrefix',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(t.n, k) hasTokenLike',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge tupleElement(t.n, k) hasTokenMatch',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.1.1 hasTokenPrefix',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.1.1 hasTokenLike',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested sub index merge t.1.1 hasTokenMatch',
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_sub_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.n.k hasTokenPrefix',
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.n.k hasTokenLike',
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.n.k hasTokenMatch',
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(t.n, k) hasTokenPrefix',
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(t.n, k) hasTokenLike',
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table tupleElement(t.n, k) hasTokenMatch',
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.1.1 hasTokenPrefix',
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.1.1 hasTokenLike',
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index table t.1.1 hasTokenMatch',
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.n.k hasTokenPrefix',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.n.k hasTokenLike',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.n.k hasTokenMatch',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(t.n, k) hasTokenPrefix',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(tupleElement(t.n, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(t.n, k) hasTokenLike',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(tupleElement(t.n, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge tupleElement(t.n, k) hasTokenMatch',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(tupleElement(t.n, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.1.1 hasTokenPrefix',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.1.1 hasTokenLike',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested chain index merge t.1.1 hasTokenMatch',
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_chain_merge WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

-- A tuple computed in the query is not the table column, so it keeps the default tokenizer.
SELECT 'nested computed tuple hasTokenPrefix', count() FROM tab_sub WHERE hasTokenPrefix(tupleElement(tupleElement(if(id < 1000, t, CAST(tuple(tuple('x')), 'Tuple(n Tuple(k String))')), 'n'), 'k'), 'env:prod');
SELECT 'nested computed tuple hasTokenLike', count() FROM tab_sub WHERE hasTokenLike(tupleElement(tupleElement(if(id < 1000, t, CAST(tuple(tuple('x')), 'Tuple(n Tuple(k String))')), 'n'), 'k'), 'env:prod-%');
SELECT 'nested computed tuple hasTokenMatch', count() FROM tab_sub WHERE hasTokenMatch(tupleElement(tupleElement(if(id < 1000, t, CAST(tuple(tuple('x')), 'Tuple(n Tuple(k String))')), 'n'), 'k'), '^env:prod-(eu|us)$');

DROP TABLE tab_sub_merge;
DROP TABLE tab_chain_merge;
DROP TABLE tab_sub;
DROP TABLE tab_chain;

-- The Nullable rule holds at every level of the chain: a Nullable inner tuple with a String element is mapped.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Nullable(Tuple(k String))),
    INDEX idx_t(tupleElement(tupleElement(t, 'n'), 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');

INSERT INTO tab SELECT number, tuple(if(number < 16, tuple('env:prod-eu'), NULL)) FROM numbers(64);

SELECT 'nested nullable tuple table t.n.k hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple table t.n.k hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple table t.n.k hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple table t.1.1 hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1.1, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple table t.1.1 hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple table t.1.1 hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1.1, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple merge tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple merge tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple merge tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab_merge;
DROP TABLE tab;

-- An Array element of a Nullable inner tuple is not mapped, so t.n.k keeps the default tokenizer.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Nullable(Tuple(k Array(String)))),
    INDEX idx_t(tupleElement(tupleElement(t, 'n'), 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, tuple(if(number < 16, tuple(['env:prod-eu']), NULL)) FROM numbers(64);

SELECT 'nested nullable tuple array table tupleElement(tupleElement(t, n), k) hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple array table tupleElement(tupleElement(t, n), k) hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple array table tupleElement(tupleElement(t, n), k) hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple array table t.n.k hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple array table t.n.k hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested nullable tuple array table t.n.k hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

SET enable_nullable_tuple_type = DEFAULT;

-- Before the subcolumn rewrite, m['k'] finds the index on m[1] of an Enum key, and m[1] the index on m['k'].
CREATE TABLE tab
(
    id UInt32,
    m Map(Enum8('k' = 1, 'x' = 2), String),
    INDEX idx_1(m[1]) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576,
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

CREATE TABLE tab_name
(
    id UInt32,
    m Map(Enum8('k' = 1, 'x' = 2), String),
    INDEX idx_k(m['k']) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576,
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, if(number < 16, map('k', 'env:prod-eu'), map('x', 'env:prod-eu')) FROM numbers(64);
INSERT INTO tab_name SELECT * FROM tab;

SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenPrefix(m[1], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenPrefix(m[1], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenLike(m[1], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenLike(m[1], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenMatch(m[1], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'Enum key other spelling', count() FROM tab_name WHERE hasTokenMatch(m[1], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;

DROP TABLE tab;
DROP TABLE tab_name;

SET optimize_functions_to_subcolumns = DEFAULT;

