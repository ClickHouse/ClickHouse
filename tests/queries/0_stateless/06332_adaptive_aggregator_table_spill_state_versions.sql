-- Each block writes one row per key to disk. Merging the two states needs the initialization flag of
-- each bitmap and the distinction between an empty string and an empty `groupConcat` state.
SELECT
    toUInt64(number % 2) AS k,
    groupBitmapAnd(bitmapBuild([number, 42])),
    groupBitmapOr(bitmapBuild([number])),
    groupBitmapXor(bitmapBuild([number])),
    groupConcat(',')('')
FROM numbers(4)
GROUP BY k
ORDER BY k
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1, max_block_size = 2,
    adaptive_aggregator_freeze_threshold = 1000, adaptive_aggregator_freeze_threshold_bytes = 0,
    max_bytes_before_external_group_by = 1, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
