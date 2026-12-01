-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A reader of a data part in Parquet format prepares only the row groups of its task, without a pass over all
-- the row groups of the part, so it finds a row group of the task among them, and knows the rows of the file that
-- a row group has (which is what its columns are written to the columns cache by), without the other row groups.
-- Here a part of many small row groups is read in tasks of one or a few row groups, in any order of the tasks.

SET allow_experimental_parquet_parts = 1;
SET enable_parallel_replicas = 0;
-- Read the columns instead of computing the aggregate functions from the column statistics.
SET use_statistics_for_sum_avg_aggregation = 0, optimize_use_implicit_projections = 0;

DROP TABLE IF EXISTS t_parquet_small_tasks;
DROP TABLE IF EXISTS t_parquet_small_tasks_wide;

CREATE TABLE t_parquet_small_tasks (id UInt64, s String, a Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 7, parquet_row_group_granularity_bytes = 0;

CREATE TABLE t_parquet_small_tasks_wide (id UInt64, s String, a Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 7;

INSERT INTO t_parquet_small_tasks SELECT number, toString(number * 3), range(number % 5) FROM numbers(20000);
INSERT INTO t_parquet_small_tasks_wide SELECT * FROM t_parquet_small_tasks;

SELECT part_type, rows, marks FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_small_tasks' AND active;

SELECT 'tasks of one row group';
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 1, use_columns_cache = 0;
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks_wide;

SELECT 'tasks of a few row groups';
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 5, use_columns_cache = 0;

SELECT 'ranges of row groups';
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks
WHERE id BETWEEN 1000 AND 1100 OR id BETWEEN 5005 AND 5006 OR id >= 19990
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 1, use_columns_cache = 0;
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks_wide
WHERE id BETWEEN 1000 AND 1100 OR id BETWEEN 5005 AND 5006 OR id >= 19990;

SELECT 'in order';
SELECT id, s, a FROM t_parquet_small_tasks WHERE id % 4001 = 0 ORDER BY id
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 1, use_columns_cache = 0;

-- The first query writes the row groups to the columns cache by the rows of the file, the second one reads them.
SELECT 'with the columns cache';
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 1, use_columns_cache = 1;
SELECT count(), sum(id), sum(length(s)), sum(cityHash64(s)), sum(length(a)), sum(arraySum(a)) FROM t_parquet_small_tasks
WHERE id BETWEEN 1000 AND 1100 OR id BETWEEN 5005 AND 5006 OR id >= 19990
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 3, use_columns_cache = 1;
SELECT id, s, a FROM t_parquet_small_tasks WHERE id % 4001 = 0 ORDER BY id
SETTINGS max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 0,
    merge_tree_min_read_task_size = 1, use_columns_cache = 1;

DROP TABLE t_parquet_small_tasks;
DROP TABLE t_parquet_small_tasks_wide;
