-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/111788
-- Queries are analyzed with `optimize_empty_string_comparisons`, index expressions are not.
-- So a text index whose expression compares to an empty string was never matched by name.

SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_count_from_text_index = 0;

DROP TABLE IF EXISTS tab;

SELECT 'Index on an expression comparing to an empty string';

CREATE TABLE tab
(
    s String,
    INDEX idx if(s = '', 'abc', s) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES (''), ('x'), ('y'), ('z');

SELECT count() FROM tab WHERE hasAllTokens(if(s = '', 'abc', s), ['abc']) SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE hasAllTokens(if(s = '', 'abc', s), ['abc']) SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAllTokens(if(s = '', 'abc', s), ['abc'])
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAllTokens(if(s = '', 'abc', s), ['abc'])
    SETTINGS optimize_empty_string_comparisons = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on an expression already written with empty';

CREATE TABLE tab
(
    s String,
    INDEX idx if(empty(s), 'abc', s) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES (''), ('x'), ('y'), ('z');

SELECT count() FROM tab WHERE hasAllTokens(if(empty(s), 'abc', s), ['abc']) SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE hasAllTokens(if(empty(s), 'abc', s), ['abc']) SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAllTokens(if(empty(s), 'abc', s), ['abc'])
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on an alias column comparing to an empty string';

CREATE TABLE tab
(
    s String,
    a String ALIAS if(s = '', 'abc', s),
    INDEX idx a TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES (''), ('x'), ('y'), ('z');

SELECT count() FROM tab WHERE hasAllTokens(a, ['abc']) SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE hasAllTokens(a, ['abc']) SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAllTokens(a, ['abc'])
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAllTokens(a, ['abc'])
    SETTINGS optimize_empty_string_comparisons = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on mapKeys of an alias column comparing to an empty string';

CREATE TABLE tab
(
    m Map(String, String),
    fm Map(String, String) ALIAS mapFilter((k, v) -> k != '', m),
    INDEX idx mapKeys(fm) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES ({'abc':'1', '':'2'}), ({'def':'1'}), ({'ghi':'1'}), ({'jkl':'1'});

SELECT count() FROM tab WHERE mapContainsKey(fm, 'abc') SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE mapContainsKey(fm, 'abc') SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE mapContainsKey(fm, 'abc')
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE mapContainsKey(fm, 'abc')
    SETTINGS optimize_empty_string_comparisons = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on mapValues of an alias column comparing to an empty string';

CREATE TABLE tab
(
    m Map(String, String),
    fm Map(String, String) ALIAS mapFilter((k, v) -> v != '', m),
    INDEX idx mapValues(fm) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES ({'k':'abc', 'e':''}), ({'k':'def'}), ({'k':'ghi'}), ({'k':'jkl'});

SELECT count() FROM tab WHERE mapContainsValue(fm, 'abc') SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE mapContainsValue(fm, 'abc') SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE mapContainsValue(fm, 'abc')
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE mapContainsValue(fm, 'abc')
    SETTINGS optimize_empty_string_comparisons = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT 'The same index for map element access';

SELECT count() FROM tab WHERE fm['k'] = 'abc' SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE fm['k'] = 'abc' SETTINGS optimize_empty_string_comparisons = 0;

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE fm['k'] = 'abc'
    SETTINGS optimize_empty_string_comparisons = 1
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE fm['k'] = 'abc'
    SETTINGS optimize_empty_string_comparisons = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on an Array expression with a constant if and a preprocessor';

CREATE TABLE tab
(
    arr Array(String),
    INDEX idx arrayFilter(x -> if(1, x != '', 0), arr)
        TYPE text(tokenizer = 'array', preprocessor = lower(arrayFilter(x -> x != '', arr)))
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES (['Hello', '']), (['x']), (['y']), (['z']);

SELECT count() FROM tab WHERE hasAnyTokens(arrayFilter(x -> if(1, x != '', 0), arr), ['hello']) SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE hasAnyTokens(arrayFilter(x -> if(1, x != '', 0), arr), ['hello']) SETTINGS optimize_empty_string_comparisons = 0;

-- With direct read off, plan-based parallel replicas ship the filter rewritten with the preprocessor, which does not match the index:
-- https://github.com/ClickHouse/ClickHouse/issues/132520
SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tab WHERE hasAnyTokens(arrayFilter(x -> if(1, x != '', 0), arr), ['hello'])
    SETTINGS optimize_empty_string_comparisons = 1, parallel_replicas_plan_based = 0
) WHERE explain LIKE '%Name:%' OR explain LIKE '%Granules:%';

DROP TABLE tab;

SELECT 'Index on an Array expression with a constant if producing the empty string and a preprocessor';

CREATE TABLE tab
(
    arr Array(String),
    INDEX idx arrayFilter(x -> x != if(1, '', 'unused'), arr)
        TYPE text(tokenizer = 'array', preprocessor = lower(arrayFilter(x -> x != '', arr)))
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 2;

INSERT INTO tab VALUES (['Hello', '']), (['x']), (['y']), (['z']);

SELECT count() FROM tab WHERE hasAnyTokens(arrayFilter(x -> x != if(1, '', 'unused'), arr), ['hello']) SETTINGS optimize_empty_string_comparisons = 1;
SELECT count() FROM tab WHERE hasAnyTokens(arrayFilter(x -> x != if(1, '', 'unused'), arr), ['hello']) SETTINGS optimize_empty_string_comparisons = 0;

DROP TABLE tab;

SELECT 'Index on an expression reading a column only in a constant-folded branch';

CREATE TABLE tab
(
    s String,
    unused String,
    INDEX idx concat(s, if(1 = 1, '', if(unused = '', 'a', 'b'))) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ('Hello', 'ignored');

SELECT count() FROM tab WHERE hasAnyTokens(concat(s, if(1 = 1, '', if(unused = '', 'a', 'b'))), ['Hello']);

DROP TABLE tab;
