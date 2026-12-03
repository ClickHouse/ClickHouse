-- The array needle of `hasAnyTokens`, `hasAllTokens` and `hasPhrase` is a list of tokens searched verbatim,
-- so the preprocessor is not applied to it, even if it can make a value NULL or throws on the needle.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_null_if;
DROP TABLE IF EXISTS tab_throws;
DROP TABLE IF EXISTS tab_null_if_throws;

CREATE TABLE tab_null_if
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(lower(s), 'hello'))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_null_if VALUES (1, 'HELLO WORLD'), (2, 'HELLO'), (3, 'foo');

SELECT '-- nullIf(lower(s), \'hello\')';
SELECT id, hasAnyTokens(s, ['hello']), hasAllTokens(s, ['hello']), hasPhrase(s, ['hello']) FROM tab_null_if ORDER BY id;
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE hasAnyTokens(s, ['hello']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE hasAnyTokens(s, ['hello'])
SETTINGS force_data_skipping_indices = 'idx', query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE hasAllTokens(s, ['hello', 'world']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE hasPhrase(s, ['hello', 'world']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE NOT hasAnyTokens(s, ['hello']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if WHERE NOT hasAnyTokens(s, ['hello'])
SETTINGS force_data_skipping_indices = 'idx', query_plan_direct_read_from_text_index = 0;

CREATE TABLE tab_throws
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = toString(toUInt64(s)))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_throws VALUES (1, '1'), (2, '2');

SELECT '-- toString(toUInt64(s))';
SELECT id, hasAnyTokens(s, ['hello']), hasAllTokens(s, ['hello']), hasPhrase(s, ['hello']) FROM tab_throws ORDER BY id;
SELECT arraySort(groupArray(id)) FROM tab_throws WHERE hasAnyTokens(s, ['hello']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_throws WHERE hasAnyTokens(s, ['1', 'hello']) SETTINGS force_data_skipping_indices = 'idx';

CREATE TABLE tab_null_if_throws
(
    id UInt32,
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = nullIf(toString(toUInt64(s)), '0'))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_null_if_throws VALUES (1, '1'), (2, '0');

SELECT '-- nullIf(toString(toUInt64(s)), \'0\')';
SELECT id, hasAnyTokens(s, ['hello']), hasAnyTokens(s, ['0']), hasAnyTokens(s, ['1']) FROM tab_null_if_throws ORDER BY id;
SELECT arraySort(groupArray(id)) FROM tab_null_if_throws WHERE hasAnyTokens(s, ['hello']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if_throws WHERE hasAnyTokens(s, ['0', '1']) SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM tab_null_if_throws WHERE hasPhrase(s, ['0']) SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE tab_null_if;
DROP TABLE tab_throws;
DROP TABLE tab_null_if_throws;
