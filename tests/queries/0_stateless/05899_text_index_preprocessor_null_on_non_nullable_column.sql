-- A preprocessor that makes a value of a non-Nullable column NULL. The index stores no tokens for it,
-- so the row-level predicate is 0 there, the same as a direct read from the index.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_lc;
DROP TABLE IF EXISTS tab_fs;
DROP TABLE IF EXISTS tab_nullable;
DROP TABLE IF EXISTS tab_partially;

CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab VALUES (1, 'hello'), (2, ''), (3, 'foo');

SELECT '-- String';
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAnyTokens(s, 'hello');
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAnyTokens(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAnyTokens(s, 'hello') SETTINGS use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasAllTokens(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasToken(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasPhrase(s, 'hello');
SELECT arraySort(groupArray(id)) FROM tab WHERE NOT hasPhrase(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT id, hasAnyTokens(s, 'hello'), hasAllTokens(s, 'hello'), hasToken(s, 'hello'), hasPhrase(s, 'hello') FROM tab ORDER BY id;

CREATE TABLE tab_lc
(
    id UInt32,
    s LowCardinality(String),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_lc VALUES (1, 'hello'), (2, ''), (3, 'foo');

SELECT '-- LowCardinality(String)';
SELECT arraySort(groupArray(id)) FROM tab_lc WHERE NOT hasAnyTokens(s, 'hello');
SELECT arraySort(groupArray(id)) FROM tab_lc WHERE NOT hasAnyTokens(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab_lc WHERE NOT hasToken(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;

CREATE TABLE tab_fs
(
    id UInt32,
    s FixedString(5),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, 'abcde'))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_fs VALUES (1, 'hello'), (2, 'abcde'), (3, 'foo');

SELECT '-- FixedString';
SELECT arraySort(groupArray(id)) FROM tab_fs WHERE NOT hasAnyTokens(s, 'hello');
SELECT arraySort(groupArray(id)) FROM tab_fs WHERE NOT hasAnyTokens(s, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;

-- The index is added after the first insert, so the first part is read without it.
CREATE TABLE tab_partially
(
    id UInt32,
    s String
)
ENGINE = MergeTree
ORDER BY id;

SYSTEM STOP MERGES tab_partially;

INSERT INTO tab_partially VALUES (1, 'hello'), (2, ''), (3, 'foo');
ALTER TABLE tab_partially ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''));
INSERT INTO tab_partially VALUES (4, 'hello'), (5, ''), (6, 'foo');

SELECT '-- Partially materialized';
SELECT arraySort(groupArray(id)) FROM tab_partially WHERE NOT hasAnyTokens(s, 'hello');
SELECT arraySort(groupArray(id)) FROM tab_partially WHERE NOT hasToken(s, 'hello');

-- A Nullable column keeps the NULL of the row-level predicate.
CREATE TABLE tab_nullable
(
    id UInt32,
    s Nullable(String),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, ''))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_nullable VALUES (1, 'hello'), (2, ''), (3, 'foo'), (4, NULL);

SELECT '-- Nullable(String)';
SELECT id, hasAnyTokens(s, 'hello') FROM tab_nullable ORDER BY id SETTINGS query_plan_direct_read_from_text_index = 0;

DROP TABLE tab;
DROP TABLE tab_lc;
DROP TABLE tab_fs;
DROP TABLE tab_nullable;
DROP TABLE tab_partially;
