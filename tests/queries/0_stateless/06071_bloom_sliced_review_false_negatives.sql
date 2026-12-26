-- `bloom_sliced` must not prune rows that match, and must accept values its preprocessor accepts.

SET allow_experimental_bloom_sliced_index = 1;

-- Two indexes on different columns: each index must store the tokens of its own column.
DROP TABLE IF EXISTS t_two_columns;
CREATE TABLE t_two_columns
(
    s String,
    b String,
    INDEX i s TYPE bloom_sliced(tokenizer = splitByNonAlpha),
    INDEX j b TYPE bloom_sliced(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_two_columns VALUES ('needle', 'api');
SELECT count() FROM t_two_columns WHERE hasToken(s, 'needle') AND hasToken(b, 'api');
SELECT count() FROM t_two_columns WHERE hasToken(s, 'needle') AND hasToken(b, 'api') SETTINGS use_skip_indexes = 0;
DROP TABLE t_two_columns;

-- A `String` value that is not valid UTF-8 with a tokenizer that walks code points.
DROP TABLE IF EXISTS t_invalid_utf8;
CREATE TABLE t_invalid_utf8 (s String, INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3)))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_invalid_utf8 SELECT unhex('f020616263');
SELECT count() FROM t_invalid_utf8 WHERE hasToken(s, 'abc');
SELECT count() FROM t_invalid_utf8 WHERE s LIKE '%abc%';
SELECT count() FROM t_invalid_utf8 WHERE hasAllTokens(s, 'abc');
SELECT count() FROM t_invalid_utf8 WHERE s LIKE '%xyz%';
DROP TABLE t_invalid_utf8;

-- A preprocessor that is defined on every value but not on its fragments.
DROP TABLE IF EXISTS t_preprocessor_fragments;
CREATE TABLE t_preprocessor_fragments
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = base32Decode(s))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_preprocessor_fragments VALUES ('IVXGG33EMVSA====');
SELECT count() FROM t_preprocessor_fragments WHERE hasToken(s, 'IVXGG33EMVSA');
SELECT count() FROM t_preprocessor_fragments WHERE s LIKE '%GG33%';
DROP TABLE t_preprocessor_fragments;

-- A preprocessor that maps a value to NULL.
DROP TABLE IF EXISTS t_preprocessor_null;
CREATE TABLE t_preprocessor_null
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = splitByNonAlpha, preprocessor = nullIf(s, 'foo'))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_preprocessor_null VALUES ('foo'), ('foo bar');
SELECT count() FROM t_preprocessor_null WHERE hasToken(s, 'foo');
SELECT count() FROM t_preprocessor_null WHERE hasToken(s, 'bar');
DROP TABLE t_preprocessor_null;
