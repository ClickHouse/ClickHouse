-- A read computes a column from its `DEFAULT` in the parts that were written before the column was added. If the default
-- counts the rows of the task, as `rowNumberInAllBlocks` does, several tasks must not share the read.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS numbers_in_default;
CREATE TABLE numbers_in_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO numbers_in_default SELECT number FROM numbers(100);
ALTER TABLE numbers_in_default ADD COLUMN row_number UInt64 DEFAULT rowNumberInAllBlocks(), ADD COLUMN after_row_number UInt64 DEFAULT row_number + 1;
ALTER TABLE numbers_in_default ADD COLUMN added DateTime DEFAULT now();

SET max_threads = 1, max_streams_for_merge_tree_reading = 1;
-- With prefetches one stream reads with several readers, and each reader counts the rows of a default on its own.
SET allow_prefetched_read_pool_for_remote_filesystem = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 4;
SET distributed_plan_max_rows_to_broadcast = 0;
SET param__internal_cascades_cluster_node_count = 4;
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead":0,"row_cost":1,"task_start_overhead":0,"network_weight":0.001,"filter_column_read_weight":0}';
SET param__internal_join_table_stat_hints = '{"numbers_in_default": {"cardinality": 100000000}}';

SELECT '-- rule-based planner';
SET enable_cascades_optimizer = 0;
SELECT count(), uniqExact(row_number), uniqExact(after_row_number) FROM numbers_in_default;

SELECT '-- Cascades';
SET enable_cascades_optimizer = 1;
SELECT count(), uniqExact(row_number), uniqExact(after_row_number) FROM numbers_in_default;

SELECT '-- a plan document';
SET allow_experimental_query_plan_document = 1;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "numbers_in_default", "columns": ["after_row_number"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "r"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- tasks share the read of other columns, and of a default that has one value in the query';
SET enable_cascades_optimizer = 0, query_plan_remove_unused_columns = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
EXPLAIN SELECT x, added FROM numbers_in_default WHERE x % 2 = 1;

-- A new part has the values of the column, so tasks share the read again.
OPTIMIZE TABLE numbers_in_default FINAL;
SELECT '-- after a merge';
EXPLAIN SELECT row_number FROM numbers_in_default WHERE x % 2 = 1;

DROP TABLE numbers_in_default;
