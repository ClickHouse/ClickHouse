-- `bm25` takes the score of a text-search predicate from the direct read of the text index, and only one filter of a
-- read (its PREWHERE or the WHERE right above it) is read directly. A query in which a predicate on the scoring text
-- index is evaluated row-wise is rejected, instead of silently leaving the predicate out of the score.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;
-- A query with FINAL reads the text index (directly) only with this setting.
SET use_skip_indexes_if_final = 1;

DROP TABLE IF EXISTS tab_bm25_row_wise;

CREATE TABLE tab_bm25_row_wise
(
    id UInt32,
    body String,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = ReplacingMergeTree
ORDER BY id
SETTINGS index_granularity = 4, allow_experimental_text_index_scoring = 1;

INSERT INTO tab_bm25_row_wise VALUES (1, 'raft consensus'), (2, 'raft log'), (3, 'consensus quorum'), (4, 'stream');

SELECT '-- both predicates in WHERE';
SELECT id, bm25() > 0 FROM tab_bm25_row_wise WHERE hasToken(body, 'raft') AND hasToken(body, 'consensus') ORDER BY id;

SELECT '-- a predicate in PREWHERE scores as in WHERE';
SELECT
    in_prewhere.id,
    if(abs(in_prewhere.score - in_where.score) <= 1e-4, 'OK', format('MISMATCH {} vs {}', in_prewhere.score, in_where.score))
FROM
(
    SELECT id, bm25() AS score FROM tab_bm25_row_wise PREWHERE hasToken(body, 'raft')
) AS in_prewhere
INNER JOIN
(
    SELECT id, bm25() AS score FROM tab_bm25_row_wise WHERE hasToken(body, 'raft')
) AS in_where ON in_prewhere.id = in_where.id
ORDER BY in_prewhere.id;

SELECT '-- a non-text WHERE beside a scoring PREWHERE';
SELECT id, bm25() > 0 FROM tab_bm25_row_wise PREWHERE hasToken(body, 'raft') WHERE id > 1 ORDER BY id;

SELECT '-- predicates in both PREWHERE and WHERE: the WHERE is evaluated row-wise';
SELECT id, bm25() FROM tab_bm25_row_wise PREWHERE hasToken(body, 'raft') WHERE hasToken(body, 'consensus'); -- { serverError BAD_ARGUMENTS }

SELECT '-- a predicate under NOT in WHERE adds nothing to the score, so it may be evaluated row-wise';
SELECT id, bm25() > 0 FROM tab_bm25_row_wise PREWHERE hasToken(body, 'raft') WHERE NOT hasToken(body, 'consensus') ORDER BY id;

SELECT '-- FINAL with the PREWHERE applied before the merge';
SELECT id, bm25() > 0 FROM tab_bm25_row_wise FINAL PREWHERE hasToken(body, 'raft') ORDER BY id SETTINGS apply_prewhere_after_final = 0;

SELECT '-- FINAL with the PREWHERE applied after the merge: the PREWHERE is evaluated row-wise';
SELECT id, bm25() FROM tab_bm25_row_wise FINAL PREWHERE hasToken(body, 'raft') SETTINGS apply_prewhere_after_final = 1; -- { serverError BAD_ARGUMENTS }
SELECT id, bm25() FROM tab_bm25_row_wise FINAL PREWHERE hasToken(body, 'raft') WHERE hasToken(body, 'consensus') SETTINGS apply_prewhere_after_final = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE tab_bm25_row_wise;
