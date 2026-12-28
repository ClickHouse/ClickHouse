-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: lowerUTF8/upperUTF8 require a build with ICU.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lowerUTF8(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, 'ÉTÉ chargé', number < 16, 'été Chargé', 'hiver') FROM numbers(64);

SELECT 'hasAnyTokenLike(msg, Été)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Été')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Été') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'Été')) FROM tab);
SELECT 'hasAnyTokenLike(msg, CHARG%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'CHARG%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'CHARG%') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'CHARG%')) FROM tab);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Été')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = upperUTF8(lower(msg))) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, 'Charged', number < 16, 'charged', 'other') FROM numbers(64);

SELECT 'upperUTF8(lower(msg)): hasAnyTokenLike(msg, chArg%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'chArg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'chArg%') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'chArg%')) FROM tab);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'chArg%')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

