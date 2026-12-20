-- With one thread, the parts that a `GROUP BY` writes to disk are merged in the order it wrote them, so functions that depend on
-- the order of rows give the same results as without spilling: `deltaSum` of an increasing value is max - min, `any` is the
-- first row and `anyLast` the last.
SELECT k, deltaSum(n), max(n) - min(n), any(n), min(n), anyLast(n), max(n)
FROM (SELECT toString(number % 7) AS k, toUInt32(number) AS n FROM numbers(20000))
GROUP BY k ORDER BY k
SETTINGS max_threads = 1, max_block_size = 1000, enable_adaptive_aggregator = 0,
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 0,
    log_comment = '06035_external_group_by_single_stream_merge_order';

-- The query above must have written several parts to disk, otherwise it does not reach the merge.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ExternalAggregationWritePart'] >= 2, ProfileEvents['ExternalAggregationMerge'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND log_comment = '06035_external_group_by_single_stream_merge_order'
    AND type = 'QueryFinish'
    AND event_date >= yesterday();
