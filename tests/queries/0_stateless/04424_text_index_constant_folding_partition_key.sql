-- Tags: no-parallel-replicas
-- Regression test: a text index must not abort with LOGICAL_ERROR "Query builder not found for text search query"
-- when use_constant_folding_in_index_analysis folds the partition values into the filter of a part.
--
-- Direct-read virtual columns are registered against the unsubstituted condition, but the
-- granule analyzer was built from the per-partition constant-folded condition, whose search
-- queries hash differently. The reader then failed to find the query builder. A read whose
-- text index can be read directly now keeps constant folding off for all its index conditions.

SET allow_experimental_full_text_index = 1;
SET use_constant_folding_in_index_analysis = 1;
SET explain_query_plan_default = 'legacy';
-- Pin the direct-read toggles: CI randomization can set them false, and then the text-index
-- virtual-column rewrite never runs, routing the query through ordinary skip-index analysis and
-- silently bypassing the failing lookup this test guards. query_plan_text_index_add_hint = 1 keeps
-- the LIKE query in Hint (non-None) mode so it emits a direct-read virtual column.
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    s String,
    INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)) GRANULARITY 1
)
ENGINE = MergeTree PARTITION BY s ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO tab (s) VALUES ('Hello, world!');
INSERT INTO tab (s) VALUES ('ClickHouse is the fastest OLAP database');

SELECT s FROM tab WHERE s LIKE '%the fastest OLAP database%';
SELECT count() FROM tab WHERE hasToken(lower(s), 'clickhouse');

-- The query above reads the text index directly.
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT s FROM tab WHERE s LIKE '%the fastest OLAP database%')
WHERE explain ILIKE '%__text_index_idx_s_like%';

DROP TABLE tab;

-- The text-indexed column is not the partition key: each partition folds away a different branch of the disjunction.
DROP TABLE IF EXISTS tab_disjunction;

CREATE TABLE tab_disjunction
(
    p UInt8,
    t String,
    q UInt8,
    INDEX idx_t (t) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1,
    INDEX idx_q (q) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree PARTITION BY p ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO tab_disjunction VALUES (1, 'a', 1), (1, 'b', 2), (1, 'c', 3);
INSERT INTO tab_disjunction VALUES (2, 'a', 1), (2, 'b', 2), (2, 'c', 3);

SELECT count() FROM tab_disjunction WHERE (p = 1 AND hasToken(t, 'a')) OR (p = 2 AND hasToken(t, 'b'));

-- The plan optimizer reads the text index directly even where the subquery disables it.
SELECT count() > 0 FROM
(
    EXPLAIN actions = 1
    SELECT count() FROM (SELECT * FROM tab_disjunction WHERE (p = 1 AND hasToken(t, 'a')) OR (p = 2 AND hasToken(t, 'b')) SETTINGS query_plan_direct_read_from_text_index = 0)
)
WHERE explain ILIKE '%__text_index_idx_t_hasToken%';
SELECT count() FROM (SELECT * FROM tab_disjunction WHERE (p = 1 AND hasToken(t, 'a')) OR (p = 2 AND hasToken(t, 'b')) SETTINGS query_plan_direct_read_from_text_index = 0);

-- The disjunction analysis combines the conditions of both indexes by position, so none of them may be folded.
SELECT p, t, q FROM tab_disjunction WHERE (p = 1 AND hasToken(t, 'a') AND q = 1) OR (p = 2 AND hasToken(t, 'b') AND q = 2)
ORDER BY p
SETTINGS use_skip_indexes_for_disjunctions = 1;

DROP TABLE tab_disjunction;
