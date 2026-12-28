-- A NULL has no tokens, also where the bytes stored under it make tokens: a NULL `FixedString` stores zeros, and the
-- postprocessor maps their n-grams to the same '#' as the needle '123'. Applies to a NULL of the column, to a NULL that
-- the preprocessor makes of 'abcdef', and to NULL map values and array elements. Zeros that are not NULL do match.
-- The part with ids 11..15 has no index, so it uses the row-level fallback of direct read.
-- Each line shows: f, NOT f, isNull(f) as filters, and the values of f.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    id UInt32,
    s Nullable(FixedString(6)),
    m Map(String, Nullable(FixedString(6))),
    a Array(Nullable(FixedString(6)))
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
SYSTEM STOP MERGES tab;

INSERT INTO tab VALUES
    (11, NULL, map(), [NULL]),
    (12, 'abcdef', map('k', NULL), ['abcdef', NULL]),
    (13, '12345', map('k', '12345'), [NULL, '12345']),
    (14, '\0\0\0\0\0\0', map('k', '\0\0\0\0\0\0'), ['\0\0\0\0\0\0']),
    (15, 'hello', map('k', 'hello'), ['hello']);

ALTER TABLE tab
    ADD INDEX idx_s s TYPE text(tokenizer = ngrams(3), preprocessor = nullIf(s, 'abcdef'), postprocessor = if(match(s, '[a-z]'), s, '#')),
    ADD INDEX idx_m mapValues(m) TYPE text(tokenizer = ngrams(3), postprocessor = if(match(mapValues(m), '[a-z]'), mapValues(m), '#')),
    ADD INDEX idx_a a TYPE text(tokenizer = ngrams(3), preprocessor = nullIf(a, 'abcdef'), postprocessor = if(match(a, '[a-z]'), a, '#'));

INSERT INTO tab SELECT id - 10, s, m, a FROM tab;

SELECT 'direct read';
SELECT 'hasAnyTokens(s, \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'hasAllTokens(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'hasPhrase(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'hasAnyTokens(m[\'k\'], \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(m['k'], '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(m['k'], '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'hasAllTokens(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'hasPhrase(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;

SELECT 'no direct read';
SELECT 'hasAnyTokens(s, \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAllTokens(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasPhrase(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAnyTokens(m[\'k\'], \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(m['k'], '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(m['k'], '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasAllTokens(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'hasPhrase(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;

SELECT 'no skip indexes';
SELECT 'hasAnyTokens(s, \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(s, '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(s, '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(s, '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAllTokens(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasPhrase(s, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(s, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(s, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(s, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAnyTokens(m[\'k\'], \'123\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAnyTokens(m['k'], '123') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAnyTokens(m['k'], '123')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAnyTokens(m['k'], '123') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasAllTokens(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasAllTokens(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasAllTokens(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasAllTokens(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;
SELECT 'hasPhrase(a, \'1234\')',
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE NOT hasPhrase(a, '1234') ORDER BY id)),
    (SELECT groupArray(id) FROM (SELECT id FROM tab WHERE isNull(hasPhrase(a, '1234')) ORDER BY id)),
    (SELECT arrayStringConcat(groupArray(ifNull(toString(v), 'N'))) FROM (SELECT hasPhrase(a, '1234') AS v FROM tab ORDER BY id))
SETTINGS use_skip_indexes = 0;

DROP TABLE tab;
