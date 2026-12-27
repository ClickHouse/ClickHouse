SET enable_full_text_index = 1;
SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;

DROP TABLE IF EXISTS tab;
CREATE TABLE tab
(
    id UInt32,
    s Nullable(FixedString(6)),
    m Map(String, Nullable(FixedString(6))),
    a Array(Nullable(FixedString(6))),
    INDEX idx_s s TYPE text(tokenizer = ngrams(3), postprocessor = if(match(s, '[a-z]'), s, '#')),
    INDEX idx_m mapValues(m) TYPE text(tokenizer = ngrams(3), postprocessor = if(match(mapValues(m), '[a-z]'), mapValues(m), '#')),
    INDEX idx_a a TYPE text(tokenizer = ngrams(3), postprocessor = if(match(a, '[a-z]'), a, '#'))
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 2;

-- Genuine zero bytes and digits both produce '#'. A missing key or NULL must produce no tokens.
INSERT INTO tab VALUES
    (1, NULL, map(), [NULL]),
    (2, 'hello', map('k', 'hello'), ['hello', NULL]),
    (3, '123456', map('k', '123456'), ['123456']),
    (4, NULL, map('k', NULL), [NULL]),
    (5, '\0\0\0\0\0\0', map('k', '\0\0\0\0\0\0'), [NULL, '\0\0\0\0\0\0']);

SELECT arraySort(groupArray(id)) FROM tab WHERE hasAnyTokens(m['k'], '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasAllTokens(s, '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasAnyTokens(a, '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasPhrase(a, '1234');

SET use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM tab WHERE hasAnyTokens(m['k'], '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasAllTokens(s, '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasAnyTokens(a, '123');
SELECT arraySort(groupArray(id)) FROM tab WHERE hasPhrase(a, '1234');

DROP TABLE tab;
