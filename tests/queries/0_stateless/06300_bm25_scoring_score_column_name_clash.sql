-- Tags: no-parallel-replicas

-- The column that carries the `bm25()` score between the steps of the query must not take the name of a column of
-- the table: the stored values must be returned, not the score.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_top_k_dynamic_filtering = 1;
SET query_plan_max_limit_for_top_k_optimization = 1000;

DROP TABLE IF EXISTS tab_bm25_name_clash;

CREATE TABLE tab_bm25_name_clash
(
    id UInt32,
    body String,
    __bm25_score Float32,
    __bm25_score_1 Float32,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1;

INSERT INTO tab_bm25_name_clash VALUES (1, 'apple banana', 42, 142), (2, 'apple', 43, 143), (3, 'banana', 44, 144);

SELECT '-- PREWHERE computes the score';
SELECT id, __bm25_score, __bm25_score_1, bm25() > 0 FROM tab_bm25_name_clash PREWHERE bm25() > 0 WHERE hasToken(body, 'apple') ORDER BY id;

SELECT '-- WHERE computes the score';
SELECT id, __bm25_score, __bm25_score_1, bm25() > 0 FROM tab_bm25_name_clash WHERE hasToken(body, 'apple') ORDER BY id;

SELECT '-- top-K filter computes the score';
SELECT id, __bm25_score, __bm25_score_1 FROM tab_bm25_name_clash WHERE hasToken(body, 'apple') ORDER BY bm25() DESC LIMIT 1;

DROP TABLE tab_bm25_name_clash;
