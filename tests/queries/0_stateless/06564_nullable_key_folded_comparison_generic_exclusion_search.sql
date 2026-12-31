-- Without exact ranges, a comparison folded to a constant on a `Nullable` key (`b != 2.5` for `Nullable(UInt8)`)
-- must not make the generic exclusion search split every matching range down to single marks.
-- With the step limit far below the number of marks, such splitting would reach the limit.

DROP TABLE IF EXISTS t_nullable_fold_search;
CREATE TABLE t_nullable_fold_search (a UInt64, b Nullable(UInt8)) ENGINE = MergeTree ORDER BY (a, b)
SETTINGS allow_nullable_key = 1, index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO t_nullable_fold_search SELECT number, if(number % 2 = 0, 1, NULL) FROM numbers(10000);

SET optimize_use_implicit_projections = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0;
SET merge_tree_generic_exclusion_search_max_steps = 1000, merge_tree_coarse_index_granularity = 8;

SELECT count(a) FROM t_nullable_fold_search WHERE a != 10 AND b != 2.5 SETTINGS use_lightweight_primary_key_index_analysis = 0, log_comment = '06564_full';
SELECT count(a) FROM t_nullable_fold_search WHERE a != 10 AND b != 2.5 SETTINGS use_lightweight_primary_key_index_analysis = 1, log_comment = '06564_sparse';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['IndexGenericExclusionSearchAlgorithm'] > 0, ProfileEvents['IndexGenericExclusionSearchStepLimitReached']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06564_full', '06564_sparse')
ORDER BY log_comment;

DROP TABLE t_nullable_fold_search;
