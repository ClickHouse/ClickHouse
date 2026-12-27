-- Splitting the filter would turn the sparse column `s` into a `ColumnConst` before `byteSize` and `toColumnTypeName` see it.
SET max_threads = 1, enable_parallel_replicas = 0;
SET query_plan_filter_push_down = 0, optimize_move_to_prewhere = 0;
SET short_circuit_function_evaluation = 'disable', optimize_constant_columns_after_filter = 1;

DROP TABLE IF EXISTS sparse_bytes;
CREATE TABLE sparse_bytes (s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1;
INSERT INTO sparse_bytes SELECT if(number = 0, 'x', '') FROM numbers(100);

SELECT count() FROM sparse_bytes WHERE s = 'x' AND byteSize(s) = 17 SETTINGS query_plan_merge_filters = 0;
SELECT count() FROM sparse_bytes WHERE s = 'x' AND byteSize(s) = 17 SETTINGS query_plan_merge_filters = 1;

SELECT count() FROM sparse_bytes WHERE s = 'x' AND toColumnTypeName(s) LIKE 'Sparse%' SETTINGS query_plan_merge_filters = 0;
SELECT count() FROM sparse_bytes WHERE s = 'x' AND toColumnTypeName(s) LIKE 'Sparse%' SETTINGS query_plan_merge_filters = 1;

DROP TABLE sparse_bytes;
