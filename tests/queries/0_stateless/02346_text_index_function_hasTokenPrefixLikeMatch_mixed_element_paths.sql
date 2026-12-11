-- Tags: no-parallel-replicas
-- A map element reached through a tuple or a map takes the tokenizer of the text index on it, whether or not
-- `optimize_functions_to_subcolumns` reads it as a subcolumn, e.g. `t.n.key_k` for `tupleElement(t, 'n')['k']`.
-- Rows 0..15 hold 'env:prod-eu': the `array` tokenizer of the index finds them, the default `splitByNonAlpha` does not.

SET enable_analyzer = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

-- An index on the map element of a tuple, with_buckets map serialization.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Map(String, String)),
    INDEX idx(t.n.key_k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, tuple(map('k', if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);

SELECT 'full scan array', countIf(hasTokenPrefix(t.n['k'], 'env:prod', 'array')), countIf(hasTokenLike(t.n['k'], 'env:prod-%', 'array')), countIf(hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$', 'array')) FROM tab;
SELECT 'full scan splitByNonAlpha', countIf(hasTokenPrefix(t.n['k'], 'env:prod', 'splitByNonAlpha')), countIf(hasTokenLike(t.n['k'], 'env:prod-%', 'splitByNonAlpha')), countIf(hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$', 'splitByNonAlpha')) FROM tab;
SELECT 'tuple map with_buckets tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map with_buckets tupleElement(t, n)[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map with_buckets tupleElement(t, n)[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map with_buckets t.1[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map with_buckets t.1[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map with_buckets t.1[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- An index on the map element of a tuple, basic map serialization.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Map(String, String)),
    INDEX idx(t.n.key_k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

INSERT INTO tab SELECT number, tuple(map('k', if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);

SELECT 'tuple map basic tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map basic tupleElement(t, n)[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map basic tupleElement(t, n)[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map basic t.1[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map basic t.1[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map basic t.1[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- An index on the map element expression of a tuple, read as `t.n.key_k`.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Map(String, String)),
    INDEX idx(tupleElement(t, 'n')['k']) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, tuple(map('k', if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);

SELECT 'tuple map expression tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression tupleElement(t, n)[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression tupleElement(t, n)[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.n[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.n['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.n[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.n['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.n['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.n[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.n['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.1[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(t.1['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.1[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(t.1['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression t.1[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(t.1['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

-- Through a Merge table the setting reads the index expression itself as `t.n.key_k`.
CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');

SELECT 'tuple map expression merge tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression merge tupleElement(t, n)[k] hasTokenLike',
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'tuple map expression merge tupleElement(t, n)[k] hasTokenMatch',
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab_merge WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab_merge;
DROP TABLE tab;

-- The same for a map in a nested tuple.
CREATE TABLE tab
(
    id UInt32,
    t Tuple(n Tuple(m Map(String, String))),
    INDEX idx(t.n.m.key_k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, tuple(tuple(map('k', if(number < 16, 'env:prod-eu', 'other')))) FROM numbers(64);

SELECT 'nested tuple map tupleElement(tupleElement(t, n), m)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested tuple map tupleElement(tupleElement(t, n), m)[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(tupleElement(t, 'n'), 'm')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nested tuple map tupleElement(tupleElement(t, n), m)[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'm')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'm')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'm')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(tupleElement(t, 'n'), 'm')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- `tupleElement` of a Nullable tuple reads an empty map under NULL, the subcolumn does not, so the index is not taken.
CREATE TABLE tab
(
    id UInt32,
    t Nullable(Tuple(n Map(String, String))),
    INDEX idx(t.n.key_k) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, if(number % 2 = 0, NULL, tuple(map('k', if(number < 16, 'env:prod-eu', 'other')))) FROM numbers(64);

SELECT 'nullable tuple map tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nullable tuple map tupleElement(t, n)[k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(t, 'n')['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nullable tuple map tupleElement(t, n)[k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(t, 'n')['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'nullable tuple map tupleElement(t, n)[k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(t, 'n')['k'], 'prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- An index on the tuple element of a map element, read as `m.key_n.k`.
CREATE TABLE tab
(
    id UInt32,
    m Map(String, Tuple(k String)),
    INDEX idx(tupleElement(m['n'], 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, map('n', tuple(if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);

SELECT 'map tuple tupleElement(m[n], k) hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'map tuple tupleElement(m[n], k) hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'map tuple tupleElement(m[n], k) hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- An index on the element of a nested map, read as `m.key_n.key_k`.
CREATE TABLE tab
(
    id UInt32,
    m Map(String, Map(String, String)),
    INDEX idx(m['n']['k']) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, map('n', map('k', if(number < 16, 'env:prod-eu', 'other'))) FROM numbers(64);

SELECT 'map map m[n][k] hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(m['n']['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(m['n']['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(m['n']['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(m['n']['k'], 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'map map m[n][k] hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(m['n']['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(m['n']['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(m['n']['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(m['n']['k'], 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'map map m[n][k] hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(m['n']['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(m['n']['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(m['n']['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(m['n']['k'], '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;

-- A column `m.key_n` claims the name, so its element is not the indexed map element.
CREATE TABLE tab
(
    id UInt32,
    m Map(String, Tuple(k String)),
    `m.key_n` Tuple(k String),
    INDEX idx(tupleElement(m['n'], 'k')) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO tab SELECT number, map('n', tuple(if(number < 16, 'env:prod-eu', 'other'))), tuple(if(number >= 48, 'env:prod-eu', 'other')) FROM numbers(64);

SELECT 'claimed map tuple tupleElement(m[n], k) hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(tupleElement(m['n'], 'k'), 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple tupleElement(m[n], k) hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(tupleElement(m['n'], 'k'), 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple tupleElement(m[n], k) hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(tupleElement(m['n'], 'k'), '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple `m.key_n`.k hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'env:prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple `m.key_n`.k hasTokenLike',
    (SELECT count() FROM tab WHERE hasTokenLike(`m.key_n`.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(`m.key_n`.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenLike(`m.key_n`.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenLike(`m.key_n`.k, 'env:prod-%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple `m.key_n`.k hasTokenMatch',
    (SELECT count() FROM tab WHERE hasTokenMatch(`m.key_n`.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(`m.key_n`.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenMatch(`m.key_n`.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenMatch(`m.key_n`.k, '^env:prod-(eu|us)$') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);
SELECT 'claimed map tuple `m.key_n`.k hasTokenPrefix',
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'prod') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasTokenPrefix(`m.key_n`.k, 'prod') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1);

DROP TABLE tab;
