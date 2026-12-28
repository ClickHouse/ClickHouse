SET enable_analyzer = 1, enable_full_text_index = 1, use_query_condition_cache = 0;
DROP TABLE IF EXISTS text_array_needles;
CREATE TABLE text_array_needles
(
    id UInt64,
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO text_array_needles VALUES (1, 'I love ClickHouse');

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1;
SELECT id FROM text_array_needles WHERE hasAllTokens(s, ['ClickHouse']);
SELECT id FROM text_array_needles WHERE hasAnyTokens(s, ['ClickHouse']);
SELECT id FROM text_array_needles WHERE hasPhrase(s, ['love', 'ClickHouse']);

SET use_skip_indexes = 0, use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0;
SELECT hasToken(s, 'ClickHouse'), hasAllTokens(s, ['ClickHouse']), hasAnyTokens(s, ['ClickHouse']),
       hasPhrase(s, ['love', 'ClickHouse']), hasPhrase(s, ['ClickHouse', 'love']),
       hasPhrase(s, ['love', 'love', 'ClickHouse'])
FROM text_array_needles;
DROP TABLE text_array_needles;

-- Applying the preprocessor twice would turn 'a' into 'aaaa'. A separator must not split an array element.
CREATE TABLE text_array_needles
(
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor', support_phrase_search = 1,
        preprocessor = replaceAll(replaceAll(replaceAll(s, 'a', 'aa'), 'X', ' '), 'Z', ''))
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_phrase_search = 1;

INSERT INTO text_array_needles VALUES ('a b');
SELECT hasAllTokens(s, ['a', 'b']), hasAnyTokens(s, ['a']), hasPhrase(s, ['a', 'b']),
       hasAllTokens(s, ['aXb']), hasAnyTokens(s, ['aXb']), hasPhrase(s, ['aXb'])
FROM text_array_needles;
SELECT hasAllTokens(s, 'aXb'), hasAnyTokens(s, 'aXb'), hasPhrase(s, 'aXb'),
       hasAllTokens(s, ['a', 'a']), hasPhrase(s, ['a', 'a', 'b'])
FROM text_array_needles;
SELECT hasAllTokens(s, ['a', 'Z']), hasAnyTokens(s, ['Z']), hasPhrase(s, ['Z']),
       hasPhrase(s, ['a', '', 'Z', 'b'])
FROM text_array_needles;

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1;
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['a', 'b']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', '', 'Z', 'b']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', 'a', 'b']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['aXb']);
DROP TABLE text_array_needles;

-- Lowercasing must precede the case-sensitive token substitution.
CREATE TABLE text_array_needles
(
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s), postprocessor = replaceAll(s, 'a', 'x'))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO text_array_needles VALUES ('a b');
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['A', 'B']);
SET use_skip_indexes = 0, use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0;
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['A', 'B']);
DROP TABLE text_array_needles;

CREATE TABLE text_array_needles
(
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor', support_phrase_search = 1,
        preprocessor = nullIf(s, 'drop'))
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_experimental_text_index_phrase_search = 1;
INSERT INTO text_array_needles VALUES ('a b');
SELECT hasAnyTokens(s, ['drop', 'a']) FROM text_array_needles;
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', 'drop', 'b']);
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1;
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', 'drop', 'b']);
DROP TABLE text_array_needles;

-- NULL cannot be dropped from All or mapped to a matching token. Real empty strings still reach the postprocessor.
CREATE TABLE text_array_needles
(
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = nullIf(s, 'drop'), postprocessor = lower(s))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO text_array_needles VALUES ('a b');

SET use_skip_indexes = 0, use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0;
SELECT hasAllTokens(s, ['drop', 'a']), hasAnyTokens(s, ['drop', 'b']), hasAnyTokens(s, ['drop']),
       hasAllTokens(s, ['drop']), hasAnyTokens(s, ['']), hasAllTokens(s, ['', 'b']),
       hasPhrase(s, ['a', 'drop', 'b'])
FROM text_array_needles;

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1;
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop', 'b']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['', 'b']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', 'drop', 'b']);
DROP TABLE text_array_needles;

-- NULL cannot be dropped from All or mapped to a matching token. Real empty strings still reach the postprocessor.
CREATE TABLE text_array_needles
(
    s String,
    INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = nullIf(s, 'drop'), postprocessor = if(empty(s), 'a', s))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO text_array_needles VALUES ('a b');

SET use_skip_indexes = 0, use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0;
SELECT hasAllTokens(s, ['drop', 'a']), hasAnyTokens(s, ['drop', 'b']), hasAnyTokens(s, ['drop']),
       hasAllTokens(s, ['drop']), hasAnyTokens(s, ['']), hasAllTokens(s, ['', 'b']),
       hasPhrase(s, ['a', 'drop', 'b'])
FROM text_array_needles;

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1;
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop', 'a']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop', 'b']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['drop']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['drop']);
SELECT count() FROM text_array_needles WHERE hasAnyTokens(s, ['']);
SELECT count() FROM text_array_needles WHERE hasAllTokens(s, ['', 'b']);
SELECT count() FROM text_array_needles WHERE hasPhrase(s, ['a', 'drop', 'b']);
DROP TABLE text_array_needles;
