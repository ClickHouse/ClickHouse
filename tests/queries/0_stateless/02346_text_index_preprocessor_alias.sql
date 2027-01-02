-- Tests the preprocessor argument in text indexes with ALIAS columns, see also 02346_text_index_preprocessor

DROP TABLE IF EXISTS tab;

SELECT '-- Preprocessor referencing an ALIAS column';
-- https://github.com/ClickHouse/ClickHouse/issues/95944

CREATE TABLE tab
(
    provider Nullable(String),
    name String ALIAS ifNull(provider, 'default_name'),
    INDEX name_text_idx(name) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(name))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(provider) VALUES ('Hello World'), ('FOO bar'), (NULL);

SELECT count() FROM tab WHERE hasToken(name, 'hello');
SELECT count() FROM tab WHERE hasToken(name, 'HELLO'); -- search term is preprocessed too
SELECT count() FROM tab WHERE hasToken(name, 'world');
SELECT count() FROM tab WHERE hasToken(name, 'foo');
SELECT count() FROM tab WHERE hasToken(name, 'bar');
SELECT count() FROM tab WHERE hasToken(name, 'default'); -- from the ifNull default of the NULL row
SELECT count() FROM tab WHERE hasToken(name, 'name');
SELECT count() FROM tab WHERE hasToken(name, 'missing');

DROP TABLE tab;

SELECT '-- Preprocessor on an ALIAS column with direct read from text index disabled (row-level path)';
-- Row-level path must apply the preprocessor to the ALIAS haystack, same as direct read.

CREATE TABLE tab
(
    provider Nullable(String),
    name String ALIAS ifNull(provider, 'default_name'),
    INDEX name_text_idx(name) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(name))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(provider) VALUES ('Hello World'), ('FOO bar'), (NULL);

SELECT count() FROM tab WHERE hasToken(name, 'hello') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'HELLO') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'world') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'foo') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'bar') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'default') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'name') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasToken(name, 'missing') SETTINGS query_plan_direct_read_from_text_index = 0;

DROP TABLE tab;

SELECT '-- Preprocessor with a lambda parameter shadowing an ALIAS column';
-- The lambda parameter `x` shadows the ALIAS column `x` and must not be expanded.

CREATE TABLE tab
(
    val String,
    x String ALIAS 'shadow',
    INDEX idx(val) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(x -> upper(x), splitByChar(' ', val)), ' '))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(val) VALUES ('hello world'), ('foo bar');

SELECT count() FROM tab WHERE hasToken(val, 'HELLO');
SELECT count() FROM tab WHERE hasToken(val, 'hello'); -- search term is preprocessed too
SELECT count() FROM tab WHERE hasToken(val, 'world');
SELECT count() FROM tab WHERE hasToken(val, 'foo');
SELECT count() FROM tab WHERE hasToken(val, 'bar');
SELECT count() FROM tab WHERE hasToken(val, 'shadow'); -- 0: the lambda arg is not the ALIAS `x`

DROP TABLE tab;

SELECT '-- Preprocessor referencing an ALIAS whose body is captured by a lambda parameter is rejected';
-- `a` expands to `x`, shadowed by the lambda parameter, so it is inaccessible.
CREATE TABLE tab
(
    s String,
    x String,
    a String ALIAS x,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(x -> lower(a), splitByChar(' ', s)), ' '))
)
ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

SELECT '-- Preprocessor referencing a chained ALIAS captured by a lambda parameter is rejected';
-- `a` expands to `b` and only then to `x`, so the capture appears at the last expansion step.
CREATE TABLE tab
(
    s String,
    x String,
    b String ALIAS x,
    a String ALIAS b,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(x -> lower(a), splitByChar(' ', s)), ' '))
)
ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

SELECT '-- Preprocessor referencing an ALIAS whose compound identifier root is captured is rejected';
-- `a` expands to `t.v`, whose root `t` the lambda parameter shadows. Without checking the root, the
-- index would silently be built from the lambda-local tuple instead of the table column.
CREATE TABLE tab
(
    s String,
    t Tuple(v String),
    a String ALIAS t.v,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(t -> lower(a), [CAST(tuple('shadow'), 'Tuple(v String)')]), ''))
)
ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

SELECT '-- Preprocessor referencing a chained ALIAS through an intermediate name matching the lambda parameter';
-- `a` expands to `b` and then to `s`, so the full expansion is `lower(s)` and nothing is captured:
-- the intermediate name `b` must not be mistaken for a reference to the lambda parameter.
CREATE TABLE tab
(
    s String,
    b String ALIAS s,
    a String ALIAS b,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(b -> lower(a), splitByChar(' ', s)), ' '))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(s) VALUES ('Hello World'), ('FOO bar');

SELECT count() FROM tab WHERE hasToken(s, 'hello');
SELECT count() FROM tab WHERE hasToken(s, 'world');
SELECT count() FROM tab WHERE hasToken(s, 'foo');
SELECT count() FROM tab WHERE hasToken(s, 'missing');

DROP TABLE tab;

SELECT '-- The same capture in a non-text index expression is rejected too';
-- A stored table that has one still loads, see 05325_skip_index_alias_lambda_capture.

CREATE TABLE tab
(
    arr Array(String),
    x String,
    a String ALIAS x,
    INDEX bf arrayMap(x -> lower(a), arr) TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS allow_suspicious_indices = 1; -- { serverError BAD_ARGUMENTS }

SELECT '-- Preprocessor referencing chained ALIAS columns (a -> b -> s)';

CREATE TABLE tab
(
    s String,
    b String ALIAS s,
    a String ALIAS b,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(a))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(s) VALUES ('Hello World'), ('FOO bar');

SELECT count() FROM tab WHERE hasToken(s, 'hello');
SELECT count() FROM tab WHERE hasToken(s, 'world');
SELECT count() FROM tab WHERE hasToken(s, 'foo');
SELECT count() FROM tab WHERE hasToken(s, 'bar');
SELECT count() FROM tab WHERE hasToken(s, 'missing');

DROP TABLE tab;

SELECT '-- Preprocessor referencing an ALIAS whose body has its own shadowing lambda (not a capture)';
-- `a`'s body binds its own `x`, shadowing the outer lambda's `x`, so it is not a capture.
CREATE TABLE tab
(
    s String,
    a String ALIAS arrayStringConcat(arrayMap(x -> lower(x), splitByChar(' ', s)), ' '),
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arrayStringConcat(arrayMap(x -> upper(a), splitByChar(' ', s)), ' '))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(s) VALUES ('ab cd'), ('ef gh');

SELECT count() FROM tab;

DROP TABLE tab;

SELECT '-- Preprocessor on an ALIAS column with the sparseGrams tokenizer';

CREATE TABLE tab
(
    provider Nullable(String),
    name String ALIAS ifNull(provider, 'default_name'),
    INDEX name_text_idx(name) TYPE text(tokenizer = sparseGrams(3), preprocessor = lower(name))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab(provider) VALUES ('Hello World'), ('FOO bar'), (NULL);

SELECT count() FROM tab;

DROP TABLE tab;
