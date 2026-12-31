-- Tags: no-random-merge-tree-settings
-- A lightweight projection used as an index is read by several threads which share one
-- `MergeTreeSelectProcessor`. Its PREWHERE actions must not be adaptive, because the adaptive
-- short-circuit state is not thread safe (TSan reported a data race).

SET optimize_use_projections = 1, optimize_use_projection_filtering = 1,
    use_query_condition_cache = 0, use_indexes_refiner_in_read_pools = 0,
    max_threads_min_free_memory_per_thread = 0,
    max_projection_rows_to_use_projection_index = 1000000000,
    min_table_rows_to_use_projection_index = 0,
    merge_tree_min_rows_for_concurrent_read = 1024,
    merge_tree_min_bytes_for_concurrent_read = 0,
    max_threads = 8, max_threads_for_indexes = 0,
    enable_multiple_prewhere_read_steps = 0, compile_expressions = 0,
    enable_adaptive_short_circuit_lazy_execution = 1;

DROP TABLE IF EXISTS t_projection_adaptive;

CREATE TABLE t_projection_adaptive
(
    id UInt64, a UInt32, ok UInt8, s String, payload UInt64,
    PROJECTION p (SELECT a, ok, s, _part_offset ORDER BY a)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

INSERT INTO t_projection_adaptive
SELECT number, number % 10, number % 100 != 0, concat(if(number % 5 = 0, 'a', 'b'), toString(number)), number
FROM numbers(1000000)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000;

SELECT count(), sum(payload) FROM t_projection_adaptive WHERE a < 5 AND ok AND startsWith(s, 'a');

DROP TABLE t_projection_adaptive;
