-- Tags: no-parallel-replicas
-- Reviewer cases for the per-token pattern functions, in the current API: a prefix search is
-- `hasAnyTokenLike(x, 'prefix%')` (`hasAnyTokenPrefix` was dropped, `hasAnyTokenRegexp` was
-- never kept). Each case runs with the text index on and with `use_skip_indexes = 0`, and the
-- two counts must agree.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;

-- (a) postprocessor = lower(msg): the index is not used to prune, the functions see the raw
-- tokens, so 'Charg%' matches only 'Charged' and 'charg%' only 'charged'.
SELECT '-- postprocessor';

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

SELECT 'Charg% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes = 0);
SELECT 'charg% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

-- (b) Map element through an index on mapKeys(m), and a JSON path through an index on
-- JSONAllPaths(j): the functions keep splitByNonAlpha, the key/path index may prune.
SELECT '-- mapKeys and JSONAllPaths';

CREATE TABLE tab
(
    id UInt32,
    m Map(String, String),
    INDEX ik(mapKeys(m)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, map('k', 'env-prod'), number < 16, map('k', 'production'), number < 24, map('x', 'prod'), map('k', 'dev')) FROM numbers(64);

SELECT 'map pro% on/off/direct-read-off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'pro%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'pro%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'pro%') SETTINGS query_plan_direct_read_from_text_index = 0);

DROP TABLE tab;

CREATE TABLE tab
(
    id UInt32,
    j JSON,
    INDEX ip(JSONAllPaths(j)) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, '{"k": "env-prod"}', number < 16, '{"k": "production"}', number < 24, '{"x": "prod"}', '{"k": "dev"}') FROM numbers(64);

SELECT 'json pro% on/off/direct-read-off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(j.k::String, 'pro%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(j.k::String, 'pro%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(j.k::String, 'pro%') SETTINGS query_plan_direct_read_from_text_index = 0);

DROP TABLE tab;

-- (c) LowCardinality(String) indexed column: direct read is allowed.
SELECT '-- LowCardinality';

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

SELECT 'charg% on/off/direct-read-off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0);
SELECT '%harg% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%harg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%harg%') SETTINGS use_skip_indexes = 0);
SELECT 'all charg%/twice on/off',
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['charg%', 'twice'])),
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['charg%', 'twice']) SETTINGS use_skip_indexes = 0);
SELECT 'hasAnyTokenLike', countIf(explain LIKE '%\\_\\_text\\_index\\_%') > 0, countIf(explain LIKE '%FUNCTION hasAnyTokenLike(%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%'));

DROP TABLE tab;

-- (d) Tokenizers other than splitByNonAlpha and array on the index side: the functions use
-- the tokenizer of the index, as arrayExists over tokens() shows.
SELECT '-- ngrams and sparseGrams';

CREATE TABLE tab
(
    id UInt32,
    s_ngrams String,
    s_sparse String,
    INDEX idx_ngrams(s_ngrams) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX idx_sparse(s_sparse) TYPE text(tokenizer = sparseGrams(3, 100)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, s, s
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

SELECT 'ngrams har% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, 'har%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, 'har%') SETTINGS use_skip_indexes = 0);
SELECT 'ngrams charg% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, 'charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, 'charg%') SETTINGS use_skip_indexes = 0);
SELECT 'ngrams _ar on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, '_ar')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_ngrams, '_ar') SETTINGS use_skip_indexes = 0);
SELECT 'ngrams oracle',
    countIf(arrayExists(t -> startsWith(t, 'har'), tokens(s_ngrams, 'ngrams(3)'))),
    countIf(arrayExists(t -> startsWith(t, 'charg'), tokens(s_ngrams, 'ngrams(3)'))),
    countIf(arrayExists(t -> like(t, '_ar'), tokens(s_ngrams, 'ngrams(3)'))) FROM tab;
SELECT 'sparseGrams ged% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_sparse, 'ged%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_sparse, 'ged%') SETTINGS use_skip_indexes = 0);
SELECT 'sparseGrams %harg% on/off',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_sparse, '%harg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(s_sparse, '%harg%') SETTINGS use_skip_indexes = 0);
SELECT 'sparseGrams oracle',
    countIf(arrayExists(t -> startsWith(t, 'ged'), tokens(s_sparse, 'sparseGrams(3, 100)'))),
    countIf(arrayExists(t -> like(t, '%harg%'), tokens(s_sparse, 'sparseGrams(3, 100)'))) FROM tab;

DROP TABLE tab;
