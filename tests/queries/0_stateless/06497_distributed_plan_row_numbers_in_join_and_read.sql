-- `rowNumberInAllBlocks` counts the rows that its task gets. If several tasks shared the rows of a join or of a read that
-- computes it, each task would start from zero, so a distributed plan runs such a step in one task.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS row_numbers_left;
DROP TABLE IF EXISTS row_numbers_right;
DROP TABLE IF EXISTS row_numbers_policy;
DROP TABLE IF EXISTS row_numbers_policy_setting;
CREATE TABLE row_numbers_left (x UInt64, a UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
CREATE TABLE row_numbers_right (y UInt64, b UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 10;
CREATE TABLE row_numbers_policy (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
CREATE TABLE row_numbers_policy_setting (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
INSERT INTO row_numbers_left SELECT number + 1, number % 7 FROM numbers(1000);
INSERT INTO row_numbers_right SELECT number + 1, number % 5 FROM numbers(1000);
INSERT INTO row_numbers_policy SELECT number FROM numbers(1000);
INSERT INTO row_numbers_policy_setting SELECT number FROM numbers(1000);
CREATE ROW POLICY row_numbers_policy_06497 ON row_numbers_policy USING rowNumberInAllBlocks() < 5 TO ALL;
CREATE ROW POLICY row_numbers_policy_setting_06497 ON row_numbers_policy_setting USING x >= getSetting('max_threads') * 0 TO ALL;

SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_default_reader_bucket_count = 4, distributed_plan_default_shuffle_join_bucket_count = 4;
SET distributed_plan_max_rows_to_broadcast = 0;
SET param__internal_cascades_cluster_node_count = 4;
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead":0,"row_cost":1,"task_start_overhead":0,"network_weight":0.001,"filter_column_read_weight":0}';
SET param__internal_join_table_stat_hints = '{"row_numbers_left": {"cardinality": 100000000}, "row_numbers_right": {"cardinality": 100000000}}';
SET join_algorithm = DEFAULT;

SELECT '-- rule-based planner: inner join, left join, `PREWHERE`, row policy';
SET enable_cascades_optimizer = 0;
SELECT count() FROM row_numbers_left INNER JOIN row_numbers_right ON x = y AND a + b + rowNumberInAllBlocks() * 100 < 100;
SELECT countIf(y != 0) FROM row_numbers_left LEFT JOIN row_numbers_right ON x = y AND a + b + rowNumberInAllBlocks() * 100 < 100 SETTINGS join_use_nulls = 0;
SELECT count() FROM row_numbers_left PREWHERE rowNumberInAllBlocks() < 5;
SELECT count() FROM row_numbers_policy;

SELECT '-- Cascades: inner join, left join, `PREWHERE`, row policy';
SET enable_cascades_optimizer = 1;
SELECT count() FROM row_numbers_left INNER JOIN row_numbers_right ON x = y AND a + b + rowNumberInAllBlocks() * 100 < 100;
SELECT countIf(y != 0) FROM row_numbers_left LEFT JOIN row_numbers_right ON x = y AND a + b + rowNumberInAllBlocks() * 100 < 100 SETTINGS join_use_nulls = 0;
SELECT count() FROM row_numbers_left PREWHERE rowNumberInAllBlocks() < 5;
SELECT count() FROM row_numbers_policy;

SELECT '-- a row policy with a setting has one value in all tasks, so the tasks share the read';
SET distributed_aggregation_memory_efficient = 1;
EXPLAIN SELECT count() FROM row_numbers_policy_setting SETTINGS query_plan_remove_unused_columns = 1;
SELECT count() FROM row_numbers_policy_setting;

DROP ROW POLICY row_numbers_policy_06497 ON row_numbers_policy;
DROP ROW POLICY row_numbers_policy_setting_06497 ON row_numbers_policy_setting;
DROP TABLE row_numbers_left;
DROP TABLE row_numbers_right;
DROP TABLE row_numbers_policy;
DROP TABLE row_numbers_policy_setting;
