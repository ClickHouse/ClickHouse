-- A `bloom_sliced` preprocessor goes through the same checks as a `text` index preprocessor:
-- it must not read tables or sets, and must be deterministic.
SET allow_experimental_bloom_sliced_index = 1;

DROP TABLE IF EXISTS bloom_sliced_transform_lookup;
DROP TABLE IF EXISTS bloom_sliced_transform;

CREATE TABLE bloom_sliced_transform_lookup (value String) ENGINE = Memory;

CREATE TABLE bloom_sliced_transform
(
    id UInt64,
    text String,
    INDEX idx text TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = if(text IN (SELECT value FROM bloom_sliced_transform_lookup), text, ''))
)
ENGINE = MergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

CREATE TABLE bloom_sliced_transform
(
    id UInt64,
    text String,
    INDEX idx text TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = if(text IN bloom_sliced_transform_lookup, text, ''))
)
ENGINE = MergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

CREATE TABLE bloom_sliced_transform
(
    id UInt64,
    text String,
    INDEX idx text TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = concat(text, toString(rand())))
)
ENGINE = MergeTree ORDER BY id; -- { serverError INCORRECT_QUERY }

CREATE TABLE bloom_sliced_transform
(
    id UInt64,
    text String,
    INDEX idx text TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = lower(text))
)
ENGINE = MergeTree ORDER BY id;

ALTER TABLE bloom_sliced_transform ADD INDEX idx2 text TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = if(text IN (SELECT value FROM bloom_sliced_transform_lookup), text, '')); -- { serverError INCORRECT_QUERY }

INSERT INTO bloom_sliced_transform VALUES (1, 'Hello World'), (2, 'other');
SELECT id FROM bloom_sliced_transform WHERE hasToken(text, 'World') ORDER BY id;

DROP TABLE bloom_sliced_transform;
DROP TABLE bloom_sliced_transform_lookup;
