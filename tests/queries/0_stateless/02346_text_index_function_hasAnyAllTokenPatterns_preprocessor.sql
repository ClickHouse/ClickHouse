-- Tags: no-parallel-replicas
-- In filters and projections directly over the table, `hasAnyTokenLike` and `hasAllTokenLike` apply a `lower`/`upper`
-- preprocessor of the index to the input and to each pattern, so the result does not depend on whether the index is read.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_merge;

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

CREATE TABLE tab_merge AS tab ENGINE = Merge(currentDatabase(), '^tab$');

-- One value per granule of 8 rows, the last 4 granules have no token starting with 'charg'.
INSERT INTO tab SELECT number, multiIf(
    number < 8, 'Payment Charged twice',
    number < 16, 'REFUND CHARGED',
    number < 24, 'charged again',
    number < 32, 'recharge Failed',
    'user login ok') FROM numbers(64);

SELECT '-- lower(msg): index on, index off, direct read off, SELECT list, Merge, Merge with index off';
SELECT 'hasAnyTokenLike(msg, Charg%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'Charg%')) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, 'Charg%')),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, 'Charg%') SETTINGS use_skip_indexes = 0);
SELECT 'hasAnyTokenLike(msg, charg%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'charg%')) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, 'charg%')),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0);
SELECT 'hasAnyTokenLike(msg, %HARG%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%HARG%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%HARG%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '%HARG%') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAnyTokenLike(msg, '%HARG%')) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, '%HARG%')),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, '%HARG%') SETTINGS use_skip_indexes = 0);
SELECT 'hasAnyTokenLike(msg, [Refund, FAIL%])',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, ['Refund', 'FAIL%'])),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, ['Refund', 'FAIL%']) SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, ['Refund', 'FAIL%']) SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAnyTokenLike(msg, ['Refund', 'FAIL%'])) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, ['Refund', 'FAIL%'])),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, ['Refund', 'FAIL%']) SETTINGS use_skip_indexes = 0);
SELECT 'NOT hasAnyTokenLike(msg, CH_RGED)',
    (SELECT count() FROM tab WHERE NOT hasAnyTokenLike(msg, 'CH_RGED')),
    (SELECT count() FROM tab WHERE NOT hasAnyTokenLike(msg, 'CH_RGED') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE NOT hasAnyTokenLike(msg, 'CH_RGED') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(NOT hasAnyTokenLike(msg, 'CH_RGED')) FROM tab),
    (SELECT count() FROM tab_merge WHERE NOT hasAnyTokenLike(msg, 'CH_RGED')),
    (SELECT count() FROM tab_merge WHERE NOT hasAnyTokenLike(msg, 'CH_RGED') SETTINGS use_skip_indexes = 0);
SELECT 'hasAllTokenLike(msg, [Charg%, TWICE])',
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['Charg%', 'TWICE'])),
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['Charg%', 'TWICE']) SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, ['Charg%', 'TWICE']) SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAllTokenLike(msg, ['Charg%', 'TWICE'])) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAllTokenLike(msg, ['Charg%', 'TWICE'])),
    (SELECT count() FROM tab_merge WHERE hasAllTokenLike(msg, ['Charg%', 'TWICE']) SETTINGS use_skip_indexes = 0);
SELECT 'hasAllTokenLike(msg, Refund%)',
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, 'Refund%')),
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, 'Refund%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAllTokenLike(msg, 'Refund%') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAllTokenLike(msg, 'Refund%')) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAllTokenLike(msg, 'Refund%')),
    (SELECT count() FROM tab_merge WHERE hasAllTokenLike(msg, 'Refund%') SETTINGS use_skip_indexes = 0);

SELECT '-- the index is read';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'CHARG%')) WHERE explain LIKE '%Granules:%';
SELECT countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasAnyTokenLike(%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'CHARG%'));

SELECT '-- with the tokenizer argument: no preprocessor in any query, the index is not used';
SELECT 'hasAnyTokenLike(msg, Charg%, splitByNonAlpha)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha')) FROM tab),
    (SELECT count() FROM tab_merge WHERE hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha'));
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha')) WHERE explain LIKE '%Granules:%';
SELECT msg, hasAnyTokenLike(msg, 'Charg%', 'splitByNonAlpha') FROM tab GROUP BY msg ORDER BY msg;

SELECT '-- after GROUP BY: splitByNonAlpha without the preprocessor';
SELECT msg, hasAnyTokenLike(msg, 'charg%'), hasAnyTokenLike(msg, 'Charg%'), hasAllTokenLike(msg, ['charg%', 'again']) FROM tab GROUP BY msg ORDER BY msg;

SELECT '-- ALTER TABLE DELETE: the rows are checked with splitByNonAlpha without the preprocessor, as for hasToken';
ALTER TABLE tab DELETE WHERE hasAnyTokenLike(msg, 'charg%');
SELECT msg, count() FROM tab GROUP BY msg ORDER BY msg;
ALTER TABLE tab DELETE WHERE hasAnyTokenLike(msg, 'CHARG%');
SELECT msg, count() FROM tab GROUP BY msg ORDER BY msg;

DROP TABLE tab_merge;
DROP TABLE tab;

SELECT '-- Array(String) with lower(arr)';

CREATE TABLE tab
(
    id UInt32,
    arr Array(String),
    INDEX idx(arr) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(arr)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, ['Payment', 'Charged twice'], number < 16, ['CHARGED'], ['other']) FROM numbers(64);

SELECT 'hasAnyTokenLike(arr, Charg%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(arr, 'Charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(arr, 'Charg%') SETTINGS use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(arr, 'Charg%') SETTINGS query_plan_direct_read_from_text_index = 0),
    (SELECT countIf(hasAnyTokenLike(arr, 'Charg%')) FROM tab);
SELECT 'hasAllTokenLike(arr, [CHARG%, Twice])',
    (SELECT count() FROM tab WHERE hasAllTokenLike(arr, ['CHARG%', 'Twice'])),
    (SELECT count() FROM tab WHERE hasAllTokenLike(arr, ['CHARG%', 'Twice']) SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAllTokenLike(arr, ['CHARG%', 'Twice'])) FROM tab);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(arr, 'Charg%')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT '-- Map element index with upper(m[k]): m[k] and its subcolumn m.key_k';

CREATE TABLE tab
(
    id UInt32,
    m Map(String, String),
    INDEX idx(m['k']) TYPE text(tokenizer = splitByNonAlpha, preprocessor = upper(m['k'])) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO tab SELECT number, multiIf(number < 8, map('k', 'env Prod'), number < 16, map('k', 'PRODUCTION'), number < 24, map('x', 'prod'), map('k', 'dev')) FROM numbers(64);

SELECT 'hasAnyTokenLike(m[k], prod%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'prod%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'prod%') SETTINGS optimize_functions_to_subcolumns = 0, use_skip_indexes = 1),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'prod%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 0),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'prod%') SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1),
    (SELECT countIf(hasAnyTokenLike(m['k'], 'prod%')) FROM tab SETTINGS optimize_functions_to_subcolumns = 1);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(m['k'], 'prod%')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT '-- lowerUTF8 and compositions of the case mappings';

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

SELECT '-- replaceRegexpAll is not a case mapping: the raw values, the index is not used';

CREATE TABLE tab
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = replaceRegexpAll(msg, '[0-9]', '')) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

-- With the preprocessor, the token '123' would not exist.
INSERT INTO tab SELECT number, if(number < 8, 'Charged 123', 'other') FROM numbers(64);

SELECT 'hasAnyTokenLike(msg, 12%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '12%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '12%') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, '12%')) FROM tab);
SELECT 'hasAnyTokenLike(msg, charg%)',
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%')),
    (SELECT count() FROM tab WHERE hasAnyTokenLike(msg, 'charg%') SETTINGS use_skip_indexes = 0),
    (SELECT countIf(hasAnyTokenLike(msg, 'charg%')) FROM tab);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE hasAnyTokenLike(msg, '12%')) WHERE explain LIKE '%Granules:%';

DROP TABLE tab;
