-- With plan-based parallel replicas, the replicas that read the parts compute the score. A `bm25()` call in a step that
-- stays on the initiator (e.g. in a projection lifted above the sorting) cannot be computed there, so such a query is
-- not distributed, instead of throwing an exception.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;

SET enable_parallel_replicas = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
SET parallel_replicas_min_number_of_rows_per_replica = 0;
SET query_plan_execute_functions_after_sorting = 1;

DROP TABLE IF EXISTS tab_bm25_plan_based;

CREATE TABLE tab_bm25_plan_based
(
    id UInt32,
    body String,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, allow_experimental_text_index_scoring = 1;

INSERT INTO tab_bm25_plan_based VALUES (1, 'raft consensus raft log'), (2, 'raft log'), (3, 'consensus quorum'), (4, 'raft'), (5, 'stream'), (6, 'raft leader election term log');

SELECT '-- above the sorting';
SELECT id, round(bm25(), 3) FROM tab_bm25_plan_based WHERE hasToken(body, 'raft') ORDER BY id;

SELECT '-- above the window';
SELECT id, round(bm25(), 3), count() OVER () FROM tab_bm25_plan_based WHERE hasToken(body, 'raft') ORDER BY id;

SELECT '-- in a subquery with a limit';
SELECT count(), round(sum(score), 3) FROM (SELECT id, bm25() AS score FROM tab_bm25_plan_based WHERE hasToken(body, 'raft') ORDER BY id LIMIT 3);

SELECT '-- sorting by the score and aggregation of the score are still distributed';
SELECT id, round(bm25(), 3) FROM tab_bm25_plan_based WHERE hasToken(body, 'raft') ORDER BY bm25() DESC, id LIMIT 2;
SELECT count() > 0 FROM (EXPLAIN SELECT id, round(bm25(), 3) FROM tab_bm25_plan_based WHERE hasToken(body, 'raft') ORDER BY bm25() DESC, id LIMIT 2) WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT round(sum(bm25()), 3) FROM tab_bm25_plan_based WHERE hasToken(body, 'raft');
SELECT count() > 0 FROM (EXPLAIN SELECT round(sum(bm25()), 3) FROM tab_bm25_plan_based WHERE hasToken(body, 'raft')) WHERE explain LIKE '%ReadFromParallelReplicas%';

DROP TABLE tab_bm25_plan_based;
