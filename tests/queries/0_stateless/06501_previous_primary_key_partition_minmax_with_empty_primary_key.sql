-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- A data part written with a previous primary key uses the bounds of the partition minmax index for that key
-- (`use_partition_minmax_for_primary_key_pruning`) also when the primary key of the table is empty.

SET allow_experimental_modify_sorting_key = 1;
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_previous_pk_minmax_empty;

CREATE TABLE t_previous_pk_minmax_empty (event_time UInt32, id UInt32)
ENGINE = MergeTree PARTITION BY intDiv(event_time, 1000) ORDER BY (id, event_time)
SETTINGS index_granularity = 1, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0,
    primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 1, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_previous_pk_minmax_empty SELECT number % 10, intDiv(number, 10) FROM numbers(100000);

SELECT count() FROM t_previous_pk_minmax_empty WHERE (id = 0 AND event_time = 1) OR event_time > 1000
SETTINGS use_partition_minmax_for_primary_key_pruning = 1, max_rows_to_read = 100;

ALTER TABLE t_previous_pk_minmax_empty MODIFY PRIMARY KEY tuple();

SELECT count() FROM t_previous_pk_minmax_empty WHERE (id = 0 AND event_time = 1) OR event_time > 1000
SETTINGS use_partition_minmax_for_primary_key_pruning = 1, max_rows_to_read = 100;

-- Without the setting the part is read wider.
SELECT count() FROM t_previous_pk_minmax_empty WHERE (id = 0 AND event_time = 1) OR event_time > 1000
SETTINGS use_partition_minmax_for_primary_key_pruning = 0, max_rows_to_read = 100; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_previous_pk_minmax_empty;
