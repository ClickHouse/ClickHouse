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

-- The same for a lambda in the primary key.
DROP TABLE IF EXISTS t_match_key_lambda;
CREATE TABLE t_match_key_lambda (arr Array(String)) ENGINE = MergeTree ORDER BY xxHash64(arrayFilter(x -> NOT empty(x), arr)) SETTINGS index_granularity = 1;
INSERT INTO t_match_key_lambda SELECT [toString(number)] FROM numbers(100);
SELECT count() FROM t_match_key_lambda WHERE arrayFilter(x -> notEmpty(x), arr) = ['42'] SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1;
DROP TABLE t_match_key_lambda;

-- The normalized expression of a text index is computed in the time zone of the index, not of the query.
DROP TABLE IF EXISTS t_match_tz;
CREATE TABLE t_match_tz (s String, INDEX i if(s = '', toString(toDateTime(0)), s) TYPE text(tokenizer = 'array')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_tz VALUES ('');
SELECT count() FROM t_match_tz WHERE if(s = '', toString(toDateTime(0)), s) = '1970-01-01 09:00:00'
    SETTINGS session_timezone = 'Asia/Tokyo', optimize_empty_string_comparisons = 1;
DROP TABLE t_match_tz;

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

-- A typed `JSON` path is a `JSON` column of its own, not a dynamic path of its parent.
DROP TABLE IF EXISTS t_match_typed_json;
CREATE TABLE t_match_typed_json (j JSON(a JSON), INDEX i JSONAllValues(j.a) TYPE text(tokenizer = 'array') GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_typed_json VALUES ('{"a":{"b":"foo bar"}}');
SELECT count() FROM t_match_typed_json WHERE hasAnyTokens(j.a.b::String, ['foo bar']) SETTINGS force_data_skipping_indices = 'i';
DROP TABLE t_match_typed_json;

-- A column named like a path below a typed path of another type does not own that path.
DROP TABLE IF EXISTS t_match_typed_shadow;
CREATE TABLE t_match_typed_shadow (j JSON(a String), `j.a.c` JSON, INDEX i JSONAllValues(`j.a.c`) TYPE text(tokenizer = 'array') GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_typed_shadow VALUES ('{"a.c.b":"hit"}', '{}');
SELECT count() FROM t_match_typed_shadow WHERE j.a.c.b::String = 'hit';
DROP TABLE t_match_typed_shadow;

-- Nor does a typed `JSON` path own a longer typed path next to it.
DROP TABLE IF EXISTS t_match_typed_sibling;
CREATE TABLE t_match_typed_sibling (j JSON(a JSON, a.b String), INDEX i JSONAllValues(j.a) TYPE text(tokenizer = 'array') GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_typed_sibling VALUES ('{"a.b":"hit", "a":{}}');
SELECT count() FROM t_match_typed_sibling WHERE j.a.b = 'hit';
DROP TABLE t_match_typed_sibling;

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

-- The rewrite changes the argument names that `formatRow` writes, so the index is not used.
DROP TABLE IF EXISTS t_match_format_row;
CREATE TABLE t_match_format_row (a Array(String), INDEX i arrayMap(x -> formatRow('TSVWithNames', x = ''), a) TYPE text(tokenizer = 'array') GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_match_format_row VALUES (['hit']);
SELECT count() FROM t_match_format_row WHERE has(arrayMap(x -> formatRow('TSVWithNames', empty(x)), a), 'empty(x)\n0\n');
DROP TABLE t_match_format_row;
