-- In the streaming `group_by_each_block_no_merge` mode every block is aggregated in a fresh table. The bytes of the
-- already flushed tables must not stay charged to the aggregation memory tracker: otherwise their sum is taken as the
-- size of the live aggregation state, and every following small block is converted to two-level.
-- Each block has at most 1000 keys, far below the byte threshold, so no table has to be converted.

SELECT sum(c)
FROM
(
    SELECT toUInt64(number % 1001) AS k, count() AS c
    FROM numbers_mt(2000000)
    GROUP BY k
)
SETTINGS group_by_each_block_no_merge = 1,
    max_block_size = 1000, max_threads = 4,
    max_threads_min_free_memory_per_thread = 0,
    group_by_two_level_threshold = 0,
    group_by_two_level_threshold_bytes = 10000000,
    use_aggregation_memory_tracker = 1,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0,
    log_comment = '05996_group_by_each_block_no_merge_two_level_tracker';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['AggregationConvertedToTwoLevel']
FROM system.query_log
WHERE current_database = currentDatabase()
    AND log_comment = '05996_group_by_each_block_no_merge_two_level_tracker'
    AND type = 'QueryFinish'
    AND query_kind = 'Select'
    AND query NOT LIKE '%system.query_log%';
