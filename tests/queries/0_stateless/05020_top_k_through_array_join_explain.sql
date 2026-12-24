-- Tags: no-parallel-replicas
-- no-parallel-replicas: the rewrite is skipped with parallel replicas
-- Random settings limits: index_granularity=(100, None); index_granularity_bytes=(100000, None); query_plan_push_limit_by_into_sort=(1, None)

-- Disable force_primary_key_reverse_order: Query plan output depends on sort direction
SET force_primary_key_reverse_order = 0;
-- CI may inject `query_plan_push_down_limit_below_limit_by = 0`, which takes the outer limit out of the per-stream `LIMIT BY` below.
SET query_plan_push_down_limit_below_limit_by = 1;
-- the plan reads the sizes of an array that ARRAY JOIN does not output
SET query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1;

DROP TABLE IF EXISTS t_aj_explain;

CREATE TABLE t_aj_explain (pk UInt64, x UInt64, payload String, arr Array(UInt32), arr2 Array(UInt32))
ENGINE = MergeTree ORDER BY pk;

INSERT INTO t_aj_explain
SELECT number, sipHash64(number), toString(number), range(number % 5), range(number % 3)
FROM numbers(100);

SET optimize_read_in_order = 0;
SET query_plan_optimize_lazy_materialization = 0;
SET optimize_move_to_prewhere = 0;
SET query_plan_max_limit_for_top_k_optimization = 0;
SET use_skip_indexes_for_top_k = 0;
SET use_top_k_dynamic_filtering = 0;
-- The fused element filter case needs the filter fused into `ARRAY JOIN`.
SET query_plan_fuse_filter_into_array_join = 1;
-- The `LIMIT BY` case shows the per-stream `LIMIT BY` hint that this pushes into `Sorting`.
SET query_plan_push_limit_by_into_sort = 1;
-- The chain case expects one merged filter.
SET query_plan_merge_filters = 1;

SELECT '-- disabled: Sorting remains above ArrayJoin';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 0;

SELECT '-- enabled: Sorting and guard move below ArrayJoin';
EXPLAIN PLAN description = 0
SELECT payload FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- LEFT ARRAY JOIN: Sorting moves without a guard';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain LEFT ARRAY JOIN arr ORDER BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- guard spans every joined column';
SELECT trim(replaceRegexpOne(explain, '^.*Filter column: ', ''))
FROM
(
    EXPLAIN PLAN
    SELECT x, arr, arr2 FROM t_aj_explain ARRAY JOIN arr, arr2 ORDER BY x LIMIT 10
    SETTINGS enable_unaligned_array_join = 1, query_plan_top_k_through_array_join = 1
)
WHERE explain LIKE '%Filter column:%';

SELECT '-- chained ARRAY JOIN: the sort moves below both';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ARRAY JOIN arr2 ORDER BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- joined sort key: not rewritten';
EXPLAIN PLAN description = 0
SELECT arr FROM t_aj_explain ARRAY JOIN arr ORDER BY arr LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- LIMIT WITH TIES: not rewritten';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 10 WITH TIES
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- exact rows before limit: not rewritten';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 10
SETTINGS exact_rows_before_limit = 1, query_plan_top_k_through_array_join = 1;

SELECT '-- LIMIT BY blocks the rewrite';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 1 BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- several aligned arrays: not rewritten, the step checks their sizes';
EXPLAIN PLAN description = 0
SELECT x, e, e2 FROM t_aj_explain ARRAY JOIN arr AS e, arr2 AS e2 ORDER BY x LIMIT 10
SETTINGS query_plan_top_k_through_array_join = 1;

SELECT '-- fused element filter: not rewritten';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr WHERE arr > 1 ORDER BY x LIMIT 10
SETTINGS serialize_query_plan = 0, query_plan_top_k_through_array_join = 1;

SELECT '-- serialized moved plan';
SELECT count() FROM (SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY x LIMIT 10)
SETTINGS serialize_query_plan = 1, query_plan_top_k_through_array_join = 1;

SELECT '-- read in order replaces the sort: not rewritten';
EXPLAIN PLAN description = 0
SELECT x FROM t_aj_explain ARRAY JOIN arr ORDER BY pk LIMIT 10
SETTINGS optimize_read_in_order = 1, read_in_order_use_virtual_row = 0, query_plan_top_k_through_array_join = 1;

SELECT '-- read in order does not reach a read below a final DISTINCT: rewritten';
EXPLAIN PLAN description = 0
SELECT pk FROM (SELECT DISTINCT pk, x, arr FROM t_aj_explain) ARRAY JOIN arr ORDER BY pk LIMIT 10
SETTINGS optimize_read_in_order = 1, optimize_distinct_in_order = 0, allow_distinct_partitions_independently = 0, query_plan_top_k_through_array_join = 1;

DROP TABLE t_aj_explain;
