SET use_query_condition_cache = 0;

-- Both calls render as `concat(a, b, c)`, but one reads a column containing a comma.
DROP TABLE IF EXISTS t_match;
CREATE TABLE t_match
(
    a String, b String, c String, `a, b` String, `lower(a)` String,
    INDEX i_set (c, `lower(a)`, concat(a, b, c)) TYPE set(0) GRANULARITY 1,
    INDEX i_token concat(a, b, c) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text concat(a, b, c) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY concat(a, b, c) SETTINGS index_granularity = 1;

INSERT INTO t_match VALUES ('h', 'i', 't', 'ca', 'z'), ('d', 'o', 'g', 'lo', 'z');
SELECT count() FROM t_match WHERE concat(`a, b`, c) = 'cat' SETTINGS analyze_index_match_key_by_structure = 0, use_skip_indexes = 0;
SELECT count() FROM t_match WHERE concat(`a, b`, c) = 'cat' SETTINGS use_primary_key = 0;
SELECT count() FROM t_match WHERE concat(a, b, c) = 'hit' SETTINGS force_data_skipping_indices = 'i_set,i_token,i_text', use_primary_key = 0;

-- The condition on `c` can still use the composite index.
SELECT count() FROM t_match WHERE c = 't' AND lower(a) = 'h' SETTINGS force_data_skipping_indices = 'i_set';
DROP TABLE t_match;

-- Only the genuine lambda matches the normalized expression of the text index.
DROP TABLE IF EXISTS t_match_lambda;
CREATE TABLE t_match_lambda
(
    arr Array(String), `notEmpty(x)` UInt8,
    INDEX i arrayFilter(x -> x != '', arr) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_lambda VALUES (['hit'], 0);
SELECT count() FROM t_match_lambda WHERE has(arrayFilter(x -> `notEmpty(x)`, arr), 'hit');
SELECT count() FROM t_match_lambda WHERE has(arrayFilter(x -> notEmpty(x), arr), 'hit') SETTINGS force_data_skipping_indices = 'i';
DROP TABLE t_match_lambda;

-- A lambda body matches after the rewrite that its name has: `NOT empty(x)` is `notEmpty(x)`.
DROP TABLE IF EXISTS t_match_not;
CREATE TABLE t_match_not
(
    arr Array(String),
    INDEX i arrayFilter(x -> notEmpty(x), arr) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_not VALUES (['foo bar']);
SELECT hasAnyTokens(arrayFilter(x -> NOT empty(x), arr), ['foo']) FROM t_match_not;
SELECT count() FROM t_match_not WHERE hasAnyTokens(arrayFilter(x -> NOT empty(x), arr), ['foo bar']) SETTINGS force_data_skipping_indices = 'i';
DROP TABLE t_match_not;

DROP TABLE IF EXISTS t_match_json;
CREATE TABLE t_match_json
(
    j JSON, `JSONAllPaths(j)` Array(String), `JSONAllValues(j)` Array(String),
    INDEX i_token `JSONAllPaths(j)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `JSONAllValues(j)` TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_json VALUES ('{"k":"hit"}', ['other'], ['miss']);
SELECT count() FROM t_match_json WHERE j.k::String = 'hit';
DROP TABLE t_match_json;

-- A stored column can also shadow a dynamic path of a `JSON` column.
DROP TABLE IF EXISTS t_match_shadow;
CREATE TABLE t_match_shadow
(
    j JSON, `j.k` String,
    INDEX i_token JSONAllPaths(j) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text JSONAllValues(j) TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX i_bloom JSONAllPaths(j) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_shadow VALUES ('{"other":"miss"}', 'hit');
SELECT count() FROM t_match_shadow WHERE `j.k` = 'hit';
SELECT count() FROM t_match_shadow WHERE j.other::String = 'miss' SETTINGS force_data_skipping_indices = 'i_token,i_text,i_bloom';
DROP TABLE t_match_shadow;

-- Only the comparison on `s` can be rewritten to `notEmpty`.
DROP TABLE IF EXISTS t_match_enum;
CREATE TABLE t_match_enum
(
    e Enum8('' = 0, 'a' = 1), s String,
    INDEX i if(e = '', if(s != '', s, 'empty'), 'other') TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_enum VALUES ('', 'hit'), ('a', 'hit'), ('', '');
SELECT count() FROM t_match_enum WHERE hasToken(if(e = '', if(s != '', s, 'empty'), 'other'), 'hit')
    SETTINGS optimize_empty_string_comparisons = 1, force_data_skipping_indices = 'i';
DROP TABLE t_match_enum;
