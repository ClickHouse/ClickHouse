DROP TABLE IF EXISTS layered_strings;

-- Two primary-key ranges share a granule. A block of 257 rows ends one row into the fifth
-- granule, so the two readers can see different amounts of that granule before filtering.
SET max_threads = 2, max_block_size = 257, max_streams_to_max_threads_ratio = 1;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 1;
SET merge_tree_min_rows_for_concurrent_read = 64, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_read_task_size = 8, use_query_condition_cache = 0, use_columns_cache = 0;
SET force_primary_key_reverse_order = 0, enable_parallel_replicas = 0;

CREATE TABLE layered_strings (i UInt64, s String) ENGINE = MergeTree ORDER BY i
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    string_serialization_version = 'adaptive', serialization_info_version = 'with_types', auto_statistics_types = '';
INSERT INTO layered_strings SELECT number, toString(number) FROM numbers(576);
SELECT sum(s.size) FROM layered_strings;

DROP TABLE layered_strings;
