-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: each replica would sum all parts, so `guardsHold` declines the rewrite for a
-- parallel-replica read (ReadFromMergeTree::isParallelReadingFromReplicas) and the plan lines would change.

-- `count()` is answered from the text index only when the planner can recover the exact search query of
-- the predicate column (`recoverSearchQuery` in
-- src/Processors/QueryPlan/Optimizations/optimizeTrivialCountFromTextIndex.cpp). Two predicates it must
-- not answer from the index; both keep the ordinary read and must still return the correct count:
--   1. a predicate column that no index read task produced. A physical column whose name starts with the
--      text-index virtual column prefix is collected as a text predicate (`isTextIndexVirtualColumn` is
--      a plain prefix test), but no task can resolve it, so the read has to stay in place;
--   2. an empty needle list. `hasAnyTokens` returns 1 "if at least one of the needles is contained"
--      (FunctionDocumentation of hasAnyTokens, src/Functions/searchAnyAll.cpp) and `hasAllTokens` has
--      no needle to find either, so both counts are 0, as 02346_text_index_function_hasAnyAllTokens
--      expects for the same calls with the optimization turned off.

SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
-- A throwing read limit makes `ReadFromMergeTree::supportsSkipIndexesOnDataRead` false, which applies the
-- text index already while planning. An empty needle list then prunes every granule, and the optimization
-- declines on the empty read one guard before it tries to recover the search query, which is case 2 above.
SET max_rows_to_read = 0;
SET max_rows_to_read_leaf = 0;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET max_rows_to_group_by = 0; -- make_distributed_plan rejects a nonzero limit
SET make_distributed_plan = 0;
SET serialize_query_plan = 0; -- ReadFromTextIndexCount is not serializable
SET optimize_trivial_count_with_sparsity_filter = 0; -- it replaces the read step before this pass runs
SET use_query_condition_cache = 0; -- keep the read deterministic across repeated runs

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    text String,
    `__text_index_shadow` UInt8,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 0; -- an implicit minmax index is not a text index: the pass would decline earlier

INSERT INTO tab SELECT number, if(number % 2 = 0, 'alpha beta', 'gamma delta'), number % 2 FROM numbers(1000);

SELECT '-- recovered: one exact token, the count comes from the index';
SELECT trimLeft(explain) FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(text, 'delta')) WHERE explain LIKE '%ReadFromTextIndexCount%';
SELECT count() FROM tab WHERE hasToken(text, 'delta');
SELECT count() FROM tab WHERE hasToken(text, 'delta') SETTINGS query_plan_optimize_count_from_text_index = 0;

SELECT '-- not recovered: the predicate column belongs to no index read task';
SELECT count(explain) FROM (EXPLAIN SELECT count() FROM tab WHERE `__text_index_shadow`) WHERE explain LIKE '%Trivial count from text index%';
SELECT count() FROM tab WHERE `__text_index_shadow`;
SELECT count() FROM tab WHERE `__text_index_shadow` SETTINGS query_plan_optimize_count_from_text_index = 0;

-- No plan assertion here: `EXPLAIN` applies the text index while planning whatever the read limits are, so
-- its plan is decided by the empty read and says nothing about the recovery of the search query.
SELECT '-- not recovered: an empty needle list is contained in nothing';
SELECT count() FROM tab WHERE hasAnyTokens(text, []::Array(String));
SELECT count() FROM tab WHERE hasAnyTokens(text, []::Array(String)) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT count() FROM tab WHERE hasAnyTokens(text, []::Array(String)) SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab WHERE hasAllTokens(text, []::Array(String));
SELECT count() FROM tab WHERE hasAllTokens(text, []::Array(String)) SETTINGS query_plan_optimize_count_from_text_index = 0;

DROP TABLE tab;
