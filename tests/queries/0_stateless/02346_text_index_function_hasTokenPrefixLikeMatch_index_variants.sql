-- Tags: no-parallel-replicas
-- The functions must give the same result with and without the text index,
-- for a postprocessor, map and JSON columns, LowCardinality and other tokenizers.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

SELECT '-- postprocessor: the index is not used and the functions see the tokens without the postprocessor';

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, 'Charged', number < 16, 'charged', 'other') FROM numbers(64);

SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'Charg');
SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'Charg') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg');
SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenLike(msg, 'Charg%');
SELECT count() FROM tab WHERE hasTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenMatch(msg, '^C');
SELECT count() FROM tab WHERE hasTokenMatch(msg, '^C') SETTINGS use_skip_indexes = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'Charg')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

-- The tokenizer of the index still applies.
CREATE TABLE tab
(
    id UInt32,
    tag String,
    INDEX idx(tag) TYPE text(tokenizer = array, postprocessor = lower(tag)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, 'env:Prod-eu', number < 16, 'env:prod-eu', 'env:dev') FROM numbers(64);

SELECT count() FROM tab WHERE hasTokenPrefix(tag, 'env:prod');
SELECT count() FROM tab WHERE hasTokenPrefix(tag, 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(tag, 'prod');
SELECT count() FROM tab WHERE hasTokenPrefix(tag, 'prod') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(tag, 'prod', 'splitByNonAlpha');

DROP TABLE tab;

SELECT '-- map element: an index on mapKeys(m) prunes by the key, an index on mapValues(m) is not used, the functions keep splitByNonAlpha';

CREATE TABLE tab
(
    id UInt32,
    m Map(String, String),
    INDEX idx_keys(mapKeys(m)) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_values(mapValues(m)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
-- Pin the block size: a split posting list skips the index analysis read.
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, multiIf(number < 8, map('k', 'env-prod'), number < 16, map('k', 'production'), number < 24, map('x', 'prod'), map('k', 'dev')) FROM numbers(64);

SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro');
SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro', 'array');
SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro', 'array') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenLike(m['k'], 'pro%');
SELECT count() FROM tab WHERE hasTokenLike(m['k'], 'pro%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenMatch(m['k'], '^pro');
SELECT count() FROM tab WHERE hasTokenMatch(m['k'], '^pro') SETTINGS use_skip_indexes = 0;
SELECT countIf(hasTokenPrefix(m['k'], 'pro')) FROM tab;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(m['k'], 'pro')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

DROP TABLE tab;

SELECT '-- JSON path: an index on JSONAllPaths(j) prunes by the path, an index on JSONAllValues(j) is not used, the functions keep splitByNonAlpha';

CREATE TABLE tab
(
    id UInt32,
    j JSON,
    INDEX idx_paths(JSONAllPaths(j)) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_values(JSONAllValues(j)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
-- Pin the block size: a split posting list skips the index analysis read.
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, multiIf(number < 8, '{"k": "env-prod"}', number < 16, '{"k": "production"}', number < 24, '{"x": "prod"}', '{"k": "dev"}') FROM numbers(64);

SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro');
SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro', 'array');
SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro', 'array') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenLike(j.k::String, 'pro%');
SELECT count() FROM tab WHERE hasTokenMatch(j.k::String, '^pro');
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(j.k::String, 'pro')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

DROP TABLE tab;

SELECT '-- an index on JSONAllPaths(j) or mapKeys(m) next to an index on the element: the functions use the tokenizer of the element index';

-- The result is the same with direct read, without the index, without direct read, and when the dictionary scan is abandoned.
-- Each granule has two tokens with the prefix, so `text_index_like_max_matched_tokens = 1` abandons the scan.

CREATE TABLE tab
(
    id UInt32,
    j JSON,
    INDEX idx_paths(JSONAllPaths(j)) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_k(j.k::String) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, multiIf(number < 16, if(number % 2 = 0, '{"k": "env:prod-eu"}', '{"k": "env:prod-us"}'), number < 24, '{"k": "env prod"}', number < 32, '{"x": "env:prod-eu"}', '{"k": "dev"}') FROM numbers(64);

SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'env:prod');
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'env:prod') SETTINGS use_skip_indexes = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'env:prod') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'env:prod') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'env:prod', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'prod');
SELECT 'JSON', count() FROM tab WHERE hasTokenPrefix(j.k::String, 'prod') SETTINGS use_skip_indexes = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenLike(j.k::String, 'env:prod-%');
SELECT 'JSON', count() FROM tab WHERE hasTokenLike(j.k::String, 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenLike(j.k::String, 'env:prod-%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'JSON', count() FROM tab WHERE hasTokenMatch(j.k::String, '^env:prod-(eu|us)$');
SELECT 'JSON', count() FROM tab WHERE hasTokenMatch(j.k::String, '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'JSON', count() FROM tab WHERE hasTokenMatch(j.k::String, '^env:prod-(eu|us)$') SETTINGS text_index_like_max_matched_tokens = 1;

DROP TABLE tab;

-- The index on mapKeys(m) has another tokenizer, which the functions must not take.
SET optimize_functions_to_subcolumns = 0;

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
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'env:prod', 'array') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'prod');
SELECT 'Map', count() FROM tab WHERE hasTokenPrefix(m['k'], 'prod') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%');
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenLike(m['k'], 'env:prod-%') SETTINGS text_index_like_max_matched_tokens = 1;
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$');
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS use_skip_indexes = 0;
SELECT 'Map', count() FROM tab WHERE hasTokenMatch(m['k'], '^env:prod-(eu|us)$') SETTINGS text_index_like_max_matched_tokens = 1;

DROP TABLE tab;

SELECT '-- a missing map key or JSON path reads the default value, where the tokenizer of the element index can find a token';

-- A missing FixedString(8) value is eight NUL bytes: no token with splitByNonAlpha, one token with array.
-- The index on mapKeys(m) or JSONAllPaths(j) must not skip the granule without the key or the path, whose rows match.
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

SELECT 'FixedString', count() FROM tab WHERE hasTokenPrefix(m['k'], '');
SELECT 'FixedString', count() FROM tab WHERE hasTokenPrefix(m['k'], '') SETTINGS use_skip_indexes = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenPrefix(m['k'], '') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%');
SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%') SETTINGS use_skip_indexes = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenLike(m['k'], '_%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]');
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]') SETTINGS use_skip_indexes = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'FixedString', count() FROM tab WHERE hasTokenMatch(m['k'], '^[^a]', 'array') SETTINGS use_skip_indexes = 0;

DROP TABLE tab;

CREATE TABLE tab
(
    id UInt32,
    j JSON,
    INDEX idx_paths(JSONAllPaths(j)) TYPE text(tokenizer = array) GRANULARITY 1,
    INDEX idx_k(j.k::FixedString(8)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', text_index_posting_list_block_size = 1048576;

INSERT INTO tab SELECT number, if(number < 8, '{"x": "abc"}', '{"k": "abc"}') FROM numbers(64);

SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenPrefix(j.k::FixedString(8), '');
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenPrefix(j.k::FixedString(8), '') SETTINGS use_skip_indexes = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenPrefix(j.k::FixedString(8), '') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenLike(j.k::FixedString(8), '_%');
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenLike(j.k::FixedString(8), '_%') SETTINGS use_skip_indexes = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenLike(j.k::FixedString(8), '_%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenMatch(j.k::FixedString(8), '^[^a]');
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenMatch(j.k::FixedString(8), '^[^a]') SETTINGS use_skip_indexes = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenMatch(j.k::FixedString(8), '^[^a]') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'JSON FixedString', count() FROM tab WHERE hasTokenMatch(j.k::FixedString(8), '^[^a]', 'array') SETTINGS use_skip_indexes = 0;

DROP TABLE tab;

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

SELECT '-- LowCardinality(String): direct read';

CREATE TABLE tab
(
    id UInt32,
    msg LowCardinality(String),
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, 'Payment charged twice', number < 16, 'recharge failed for order 12345', number % 2 = 0, 'user login ok', 'user logout ok') FROM numbers(64);

SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg');
SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE NOT hasTokenPrefix(msg, 'charg');
SELECT count() FROM tab WHERE NOT hasTokenPrefix(msg, 'charg') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenLike(msg, '%harg%');
SELECT count() FROM tab WHERE hasTokenLike(msg, '%harg%') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasTokenMatch(msg, '^[0-9]{5}$');
SELECT count() FROM tab WHERE hasTokenMatch(msg, '^[0-9]{5}$') SETTINGS use_skip_indexes = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg')) WHERE explain LIKE '%Granules:%';
SELECT 'hasTokenPrefix', countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasTokenPrefix(%') > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM tab WHERE hasTokenPrefix(msg, 'charg'));
SELECT 'hasTokenLike', countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasTokenLike(%') > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM tab WHERE hasTokenLike(msg, '%harg%'));
SELECT 'hasTokenMatch', countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasTokenMatch(%') > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM tab WHERE hasTokenMatch(msg, '^[0-9]{5}$'));

DROP TABLE tab;

SELECT '-- ngrams, sparseGrams, splitByString and asciiCJK: the functions use the tokenizer of the index, as arrayExists over tokens';

CREATE TABLE tab
(
    id UInt32,
    s_ngrams String,
    s_sparse String,
    s_split String,
    s_cjk String,
    INDEX idx_ngrams(s_ngrams) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX idx_sparse(s_sparse) TYPE text(tokenizer = sparseGrams(3, 100)) GRANULARITY 1,
    INDEX idx_split(s_split) TYPE text(tokenizer = splitByString([', ', ' '])) GRANULARITY 1,
    INDEX idx_cjk(s_cjk) TYPE text(tokenizer = asciiCJK) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, s, s, s, s
FROM
(
    SELECT number, multiIf(
        number < 8, 'Payment charged twice, order 12345',
        number < 16, 'recharge failed; order 123456',
        number < 24, 'Charging station 99 is busy',
        number < 32, '支付失败 charge x:y',
        number % 2 = 0, 'user login ok',
        'user logout ok') AS s
    FROM numbers(64)
);

SELECT 'ngrams', count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'har');
SELECT 'ngrams', count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'har') SETTINGS use_skip_indexes = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'har') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'charg');
SELECT 'ngrams', count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'charg') SETTINGS use_skip_indexes = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenLike(s_ngrams, '_ar');
SELECT 'ngrams', count() FROM tab WHERE hasTokenLike(s_ngrams, '_ar') SETTINGS use_skip_indexes = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenLike(s_ngrams, '_ar') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenMatch(s_ngrams, '^[0-9]{3}$');
SELECT 'ngrams', count() FROM tab WHERE hasTokenMatch(s_ngrams, '^[0-9]{3}$') SETTINGS use_skip_indexes = 0;
SELECT 'ngrams', count() FROM tab WHERE hasTokenMatch(s_ngrams, '^[0-9]{3}$') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'ngrams', countIf(arrayExists(t -> startsWith(t, 'har'), tokens(s_ngrams, 'ngrams(3)'))), countIf(arrayExists(t -> startsWith(t, 'charg'), tokens(s_ngrams, 'ngrams(3)'))),
    countIf(arrayExists(t -> like(t, '_ar'), tokens(s_ngrams, 'ngrams(3)'))), countIf(arrayExists(t -> match(t, '^[0-9]{3}$'), tokens(s_ngrams, 'ngrams(3)'))) FROM tab SETTINGS optimize_rewrite_array_exists_over_tokens = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'har')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenLike(s_ngrams, '_ar')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenMatch(s_ngrams, '^[0-9]{3}$')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

SELECT 'sparseGrams', count() FROM tab WHERE hasTokenPrefix(s_sparse, 'ged');
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenPrefix(s_sparse, 'ged') SETTINGS use_skip_indexes = 0;
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenPrefix(s_sparse, 'ged') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenLike(s_sparse, '%harg%');
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenLike(s_sparse, '%harg%') SETTINGS use_skip_indexes = 0;
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenLike(s_sparse, '%harg%') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenMatch(s_sparse, '^t c');
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenMatch(s_sparse, '^t c') SETTINGS use_skip_indexes = 0;
SELECT 'sparseGrams', count() FROM tab WHERE hasTokenMatch(s_sparse, '^t c') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'sparseGrams', countIf(arrayExists(t -> startsWith(t, 'ged'), tokens(s_sparse, 'sparseGrams(3, 100)'))),
    countIf(arrayExists(t -> like(t, '%harg%'), tokens(s_sparse, 'sparseGrams(3, 100)'))), countIf(arrayExists(t -> match(t, '^t c'), tokens(s_sparse, 'sparseGrams(3, 100)'))) FROM tab SETTINGS optimize_rewrite_array_exists_over_tokens = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(s_sparse, 'ged')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenLike(s_sparse, '%harg%')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenMatch(s_sparse, '^t c')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

SELECT 'splitByString', count() FROM tab WHERE hasTokenPrefix(s_split, 'x:');
SELECT 'splitByString', count() FROM tab WHERE hasTokenPrefix(s_split, 'x:') SETTINGS use_skip_indexes = 0;
SELECT 'splitByString', count() FROM tab WHERE hasTokenPrefix(s_split, 'x:') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'splitByString', count() FROM tab WHERE hasTokenLike(s_split, '%;');
SELECT 'splitByString', count() FROM tab WHERE hasTokenLike(s_split, '%;') SETTINGS use_skip_indexes = 0;
SELECT 'splitByString', count() FROM tab WHERE hasTokenLike(s_split, '%;') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'splitByString', count() FROM tab WHERE hasTokenMatch(s_split, '^[a-z]+;$');
SELECT 'splitByString', count() FROM tab WHERE hasTokenMatch(s_split, '^[a-z]+;$') SETTINGS use_skip_indexes = 0;
SELECT 'splitByString', count() FROM tab WHERE hasTokenMatch(s_split, '^[a-z]+;$') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'splitByString', countIf(arrayExists(t -> startsWith(t, 'x:'), tokens(s_split, 'splitByString([\', \', \' \'])'))),
    countIf(arrayExists(t -> like(t, '%;'), tokens(s_split, 'splitByString([\', \', \' \'])'))), countIf(arrayExists(t -> match(t, '^[a-z]+;$'), tokens(s_split, 'splitByString([\', \', \' \'])'))) FROM tab SETTINGS optimize_rewrite_array_exists_over_tokens = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(s_split, 'x:')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenLike(s_split, '%;')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenMatch(s_split, '^[a-z]+;$')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

SELECT 'asciiCJK', count() FROM tab WHERE hasTokenPrefix(s_cjk, 'x:');
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenPrefix(s_cjk, 'x:') SETTINGS use_skip_indexes = 0;
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenPrefix(s_cjk, 'x:') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenLike(s_cjk, '支');
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenLike(s_cjk, '支') SETTINGS use_skip_indexes = 0;
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenLike(s_cjk, '支') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenMatch(s_cjk, '^.:.$');
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenMatch(s_cjk, '^.:.$') SETTINGS use_skip_indexes = 0;
SELECT 'asciiCJK', count() FROM tab WHERE hasTokenMatch(s_cjk, '^.:.$') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'asciiCJK', countIf(arrayExists(t -> startsWith(t, 'x:'), tokens(s_cjk, 'asciiCJK'))),
    countIf(arrayExists(t -> like(t, '支'), tokens(s_cjk, 'asciiCJK'))), countIf(arrayExists(t -> match(t, '^.:.$'), tokens(s_cjk, 'asciiCJK'))) FROM tab SETTINGS optimize_rewrite_array_exists_over_tokens = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenPrefix(s_cjk, 'x:')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenLike(s_cjk, '支')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasTokenMatch(s_cjk, '^.:.$')) WHERE explain LIKE '%Granules:%' OR explain LIKE '%Name:%';

SELECT 'direct read', countIf(explain LIKE '%\_\_text\_index\_idx\_ngrams\_%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_sparse\_%') > 0,
    countIf(explain LIKE '%\_\_text\_index\_idx\_split\_%') > 0, countIf(explain LIKE '%\_\_text\_index\_idx\_cjk\_%') > 0
FROM (EXPLAIN actions = 1 SELECT count() FROM tab WHERE hasTokenPrefix(s_ngrams, 'har') AND hasTokenLike(s_sparse, '%harg%') AND hasTokenMatch(s_split, '^[a-z]+;$') AND hasTokenPrefix(s_cjk, 'x:'));

DROP TABLE tab;
