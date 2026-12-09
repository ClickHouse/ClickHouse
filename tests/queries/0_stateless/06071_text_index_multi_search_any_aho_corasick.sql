-- Tags: use-aho-corasick

-- With Aho-Corasick support, `multiSearchAny` accepts more than 255 constant needles, and the text index
-- must return the same rows as the function.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    str String,
    INDEX idx str TYPE text(tokenizer = ngrams(3))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1;

INSERT INTO tab VALUES (1, 'hello world'), (2, 'foo bar baz');

SELECT '-- 256 needles without a match';
SELECT count()
FROM tab
WHERE multiSearchAny(
    str,
    arrayMap(x -> 'abc' || toString(x), range(256))
)
SETTINGS use_skip_indexes = 0;
SELECT count()
FROM tab
WHERE multiSearchAny(
    str,
    arrayMap(x -> 'abc' || toString(x), range(256))
)
SETTINGS use_skip_indexes = 1;

SELECT '-- 256 needles that include a match';
SELECT id
FROM tab
WHERE multiSearchAny(
    str,
    arrayConcat(['bar'], arrayMap(x -> 'abc' || toString(x), range(255)))
)
ORDER BY id
SETTINGS use_skip_indexes = 0;
SELECT id
FROM tab
WHERE multiSearchAny(
    str,
    arrayConcat(['bar'], arrayMap(x -> 'abc' || toString(x), range(255)))
)
ORDER BY id
SETTINGS use_skip_indexes = 1;

DROP TABLE tab;
