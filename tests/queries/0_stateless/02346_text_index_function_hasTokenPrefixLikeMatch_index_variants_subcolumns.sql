-- Tags: no-parallel-replicas
-- The functions must give the same result with and without the text index for a map element or a tuple element
-- read as a subcolumn, also through a Merge table. Split out of 02346_text_index_function_hasTokenPrefixLikeMatch_index_variants.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

SELECT '-- a map element read as the subcolumn m.key_k: the functions use the tokenizer of the index on the element';

-- optimize_functions_to_subcolumns must not change the result.
SET optimize_functions_to_subcolumns = 1;

CREATE TABLE tab
(
    id UInt32,
    m Map(String, String),
    INDEX idx_keys(mapKeys(m)) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1,
    INDEX idx_k(m['k']) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, multiIf(number < 16, map('k', if(number % 2 = 0, 'env:prod-eu', 'env:prod-us')), number < 24, map('k', 'env prod'), number < 32, map('x', 'env:prod-eu'), map('k', 'dev')) FROM numbers(64);

SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod');
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'prod');
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'prod') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%');
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$');
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'Map', countIf(hasTokenPrefix(m['k'], 'env:prod')) FROM tab;

DROP TABLE tab;

-- The index on mapKeys(m) must not skip the granule without the key, as above.
CREATE TABLE tab
(
    id UInt32,
    m Map(String, FixedString(8)),
    INDEX idx_keys(mapKeys(m)) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_k(m['k']) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, if(number < 8, map(), map('k', toFixedString('abc', 8))) FROM numbers(64);

SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%');
SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%') SETTINGS use_skip_indexes = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]');
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]') SETTINGS use_skip_indexes = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]') SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE tab;

-- An index on the element of an integer key is found through the subcolumn too, e.g. m.key_1 for m[1].
CREATE TABLE tab
(
    id UInt32,
    m Map(UInt64, String),
    INDEX idx_1(m[1]) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, multiIf(number < 16, map(1, if(number % 2 = 0, 'env:prod-eu', 'env:prod-us')), number < 24, map(1, 'env prod'), number < 32, map(2, 'env:prod-eu'), map(1, 'dev')) FROM numbers(64);

SELECT 'UInt64 key', count() FROM tab WHERE hasTokenPrefix(m[1], 'env:prod');
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenPrefix(m[1], 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenPrefix(m[1], 'env:prod') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenPrefix(m[1], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenPrefix(m[1], 'env:prod', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenLike(m[1], 'env:prod-%');
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenLike(m[1], 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenLike(m[1], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenMatch(m[1], '^env:prod-(eu|us)$');
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenMatch(m[1], '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'UInt64 key', count() FROM tab WHERE hasTokenMatch(m[1], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    id UInt32,
    m Map(Int64, String),
    INDEX idx_1(m[-1]) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, if(number < 16, map(-1, 'env:prod-eu'), map(-1, 'dev')) FROM numbers(64);

SELECT 'Int64 key', count() FROM tab WHERE hasTokenPrefix(m[-1], 'env:prod');
SELECT 'Int64 key', count() FROM tab WHERE hasTokenPrefix(m[-1], 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'Int64 key', count() FROM tab WHERE hasTokenPrefix(m[-1], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE tab;

-- An index on the subcolumn itself is found by the element function too,
-- so optimize_functions_to_subcolumns does not change the result.
CREATE TABLE tab
(
    id UInt32,
    m Map(String, String),
    t Tuple(k String),
    INDEX idx_m(m.key_k) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_t(t.k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576,
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, if(number < 16, map('k', 'env:prod-eu'), map('x', 'env:prod-eu')), tuple(if(number < 16, 'env:prod-eu', 'other')) FROM numbers(64);

SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'subcolumn index tuple', count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(t.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(t.1, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(tupleElement(t, -1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(tupleElement(t, -1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(tupleElement(t, toInt64(1)), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'subcolumn index tuple position', count() FROM tab WHERE hasTokenLike(tupleElement(t, toInt64(1)), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;

DROP TABLE tab;

-- An index on the element function is found by the subcolumn too, e.g. t.k for tupleElement(t, 'k'),
-- which optimize_functions_to_subcolumns reads through a Merge table.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(k String),
    INDEX idx_t(tupleElement(t, 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_position
(
    id UInt32,
    t Tuple(k String),
    INDEX idx_t(tupleElement(t, 1)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');
CREATE TABLE tab_position_merge AS tab_position ENGINE = Merge(currentDatabase(), '^tab_position$');

INSERT INTO tab SELECT number, tuple(if(number < 16, 'env:prod-eu', 'other')) FROM numbers(64);
INSERT INTO tab_position SELECT * FROM tab;

SELECT 'element index', count() FROM tab WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 1;
SELECT 'element index', count() FROM tab WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'element index', count() FROM tab WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 1;
SELECT 'element index', count() FROM tab WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'element index', count() FROM tab WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 1;
SELECT 'element index', count() FROM tab WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'element index', count() FROM tab WHERE hasTokenPrefix(t.1, 'env:prod');
SELECT 'element index', count() FROM tab WHERE hasTokenLike(t.1, 'env:prod-%');
SELECT 'element index', count() FROM tab WHERE hasTokenMatch(t.1, '^env:prod-(eu|us)$');
SELECT 'element index', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element index', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod');
SELECT 'element position index', count() FROM tab_position WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%');
SELECT 'element position index', count() FROM tab_position WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$');
SELECT 'element position index', count() FROM tab_position WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenPrefix(tupleElement(t, 1), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenPrefix(tupleElement(t, 1), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenPrefix(tupleElement(t, 1), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenPrefix(tupleElement(t, 1), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenLike(tupleElement(t, 1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenLike(tupleElement(t, 1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenLike(tupleElement(t, 1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenLike(tupleElement(t, 1), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenMatch(tupleElement(t, 1), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenMatch(tupleElement(t, 1), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenMatch(tupleElement(t, 1), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;
SELECT 'element position index', count() FROM tab_position_merge WHERE hasTokenMatch(tupleElement(t, 1), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0;

DROP TABLE tab_merge;
DROP TABLE tab_position_merge;
DROP TABLE tab;
DROP TABLE tab_position;

-- The same for a Nullable tuple, whose subcolumn t.k reads tupleElement(t, 'k') only if the element can be NULL.
SET enable_nullable_tuple_type = 1;

CREATE TABLE tab
(
    id UInt32,
    t Nullable(Tuple(k String)),
    INDEX idx_t(tupleElement(t, 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');

INSERT INTO tab SELECT number, if(number < 16, tuple('env:prod-eu'), NULL) FROM numbers(64);

SELECT 'nullable tuple', count() FROM tab WHERE hasTokenPrefix(t.k, 'env:prod');
SELECT 'nullable tuple', count() FROM tab WHERE hasTokenLike(t.k, 'env:prod-%');
SELECT 'nullable tuple', count() FROM tab WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$');
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'nullable tuple', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE tab_merge;
DROP TABLE tab;

-- An Array element of a Nullable tuple is not NULL under a NULL tuple, so t.k is another expression and keeps the default tokenizer.
CREATE TABLE tab
(
    id UInt32,
    t Nullable(Tuple(k Array(String))),
    INDEX idx_t(tupleElement(t, 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');

INSERT INTO tab SELECT number, if(number < 16, tuple(['env:prod-eu']), NULL) FROM numbers(64);

SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod');
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%');
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$');
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 1;
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenPrefix(t.k, 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 1;
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenLike(t.k, 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 1;
SELECT 'nullable tuple array', count() FROM tab WHERE hasTokenMatch(t.k, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'nullable tuple array', count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'nullable tuple array', count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'nullable tuple array', count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE tab_merge;
DROP TABLE tab;

