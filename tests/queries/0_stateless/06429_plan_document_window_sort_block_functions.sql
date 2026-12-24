-- A `window` node of a plan document sorts its input, so an expression between the sort for a window and the window
-- step would run below the sort in the document. `blockSize` and `blockSerializedSize` have no state, but their
-- values change with the blocks, and the sort makes other blocks. The export refuses such a plan.

DROP TABLE IF EXISTS t_window_blocks;

CREATE TABLE t_window_blocks (v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_window_blocks VALUES (5), (4), (3), (2), (1);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the plan runs blockSize above the sort for the window';
EXPLAIN plan_document = 1
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the plan runs blockSerializedSize above the sort for the window';
EXPLAIN plan_document = 1
SELECT v, sum(blockSerializedSize(v)) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the document of the first query when the plan runs blockSize below the sort';
EXPLAIN plan_document = 1
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 0;

DROP TABLE t_window_blocks;
