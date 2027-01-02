-- Text-search functions apply the expressions of the text index to their own argument, also when a column or an
-- alias of the query is named like one of these expressions or like a constant in them.
-- https://github.com/ClickHouse/ClickHouse/issues/127013

SET enable_full_text_index = 1;
SET use_query_condition_cache = 0;
SET query_plan_execute_functions_after_sorting = 1;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_columns;
DROP TABLE IF EXISTS tab_sets;
DROP VIEW IF EXISTS view_names;
DROP TABLE IF EXISTS tab_names;

CREATE TABLE tab
(
    id UInt64,
    s String,
    p String,
    arr Array(String),
    other String,
    other_arr Array(String),
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)),
    INDEX idx_p p TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(p)),
    INDEX idx_arr arr TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(arr))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab VALUES (1, 'FOO bar', 'FOO bar', ['FOO bar'], 'zzz', ['zzz']), (2, 'zzz', 'zzz', ['zzz'], 'foo', ['foo']);

SELECT 'aliases';
SELECT id, hasToken(s, 'foo'), other AS `lower(s)` FROM tab ORDER BY s;
SELECT id, hasToken(s, 'foo'), other AS `lower(s)_0__index_transform` FROM tab ORDER BY s;
SELECT id, hasToken(p, 'foo'), other_arr AS `tokens(p, 'splitByNonAlpha')` FROM tab ORDER BY p;
SELECT id, hasPhrase(arr, 'foo bar'), other_arr AS `['foo', 'bar']` FROM tab ORDER BY id;

SELECT 'the preprocessor is evaluated once';
SELECT count() FROM
(
    EXPLAIN actions = 1, pretty = 0, compact = 0
    SELECT id, hasToken(s, 'foo'), hasToken(s, 'bar'), hasAnyTokens(s, 'zzz') FROM tab ORDER BY s
    SETTINGS enable_parallel_replicas = 0
)
WHERE explain LIKE '%FUNCTION lower(%';

CREATE TABLE tab_columns (id UInt64, s String, `lower(s)` String, `1` UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_columns VALUES (1, 'FOO bar', 'zzz', 9), (2, 'zzz', 'foo', 1);

-- The index is not built for the existing part, so the predicates are evaluated on the rows.
ALTER TABLE tab_columns ADD INDEX idx s TYPE text(tokenizer = splitByNonAlpha, preprocessor = substring(lower(s), 1, 10));

SELECT 'columns';
SELECT id FROM tab_columns WHERE hasToken(s, 'foo') AND `lower(s)` != 'bar';
SELECT id FROM tab_columns WHERE hasToken(s, 'foo') AND `1` != 0;

SELECT 'mutation';
ALTER TABLE tab_columns DELETE WHERE hasToken(s, 'foo') AND `lower(s)` != 'bar' SETTINGS mutations_sync = 2;
SELECT id FROM tab_columns;

-- The lists of two indexes must not be mixed up.
CREATE TABLE tab_sets
(
    id UInt64,
    a String,
    b String,
    INDEX idx_a a TYPE text(tokenizer = splitByNonAlpha, preprocessor = if(a IN ('x'), 'hit', a)),
    INDEX idx_b b TYPE text(tokenizer = splitByNonAlpha, postprocessor = if(b IN ('y'), 'hit', b))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_sets VALUES (1, 'x', 'x'), (2, 'y', 'y'), (3, 'x', 'y');

SELECT 'two indexes with different lists';
SELECT id, hasToken(a, 'hit'), hasToken(b, 'hit') FROM tab_sets ORDER BY id;

-- `PREWHERE` and `WHERE` are rewritten separately, and the second one is then merged into the first one by name.
SELECT id FROM tab_sets PREWHERE hasToken(a, 'hit') WHERE hasToken(b, 'hit')
SETTINGS optimize_prewhere_after_pushdown = 1, query_plan_direct_read_from_text_index = 0;

-- A view and the query over it number their tables independently, so both columns are named `__table2.a` in the plan.
CREATE TABLE tab_names
(
    id UInt64,
    a String,
    b String,
    INDEX idx_a a TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(a)),
    INDEX idx_b b TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(b))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab_names VALUES (1, 'foo', 'bar'), (2, 'foo bar', 'zzz'), (3, 'zzz', 'bar');

CREATE VIEW view_names AS SELECT tab_names.id AS id, tab_names.b AS a, hasToken(tab_names.a, 'foo') AS h FROM tab_names;

SELECT 'two columns with the same name';
SELECT * FROM (SELECT id, h, hasToken(a, 'bar') FROM view_names) ORDER BY id;

DROP VIEW view_names;
DROP TABLE tab_names;
DROP TABLE tab_sets;
DROP TABLE tab_columns;
DROP TABLE tab;
