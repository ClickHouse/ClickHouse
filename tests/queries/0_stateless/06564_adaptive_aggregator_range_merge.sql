SET max_threads = 4, max_block_size = 2048, enable_adaptive_aggregator = 1;
SET adaptive_aggregator_freeze_threshold = 32, adaptive_aggregator_freeze_threshold_bytes = 0;
SET adaptive_aggregator_disable_thaw = 1, optimize_aggregation_in_order = 0;
SET group_by_two_level_threshold = 1000000, group_by_two_level_threshold_bytes = 0;
SET collect_hash_table_stats_during_aggregation = 0, max_rows_to_group_by = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- Keys alone occupy bits. Include zero and gaps across word and partition boundaries.
SELECT count(), min(k), max(k), sum(k) FROM
(
    SELECT toUInt32(number % 4097 * 3) AS k FROM numbers(16388) GROUP BY k
);

-- Inline counts include a separate `NULL` group and the largest `UInt64` key.
SELECT count(), min(k), max(k), sumIf(c, isNull(k)), sum(c) FROM
(
    SELECT nullIf(bitNot(number % toUInt64(4097)), bitNot(toUInt64(1))) AS k, count() AS c
    FROM numbers(16385) GROUP BY k
);

-- The merge reads the packed key and transfers the aggregate states to the result columns.
SELECT count(), sum(cityHash64(a, b, finalizeAggregation(s))) FROM
(
    SELECT toUInt16(number) AS a, toUInt16(bitShiftRight(number, 16)) AS b, groupArrayState(number) AS s
    FROM numbers(65537) GROUP BY a, b
);

-- A key held only in a producer's table can lie outside the range of all delayed rows.
SELECT count(), min(k), max(k), sumIf(s, k = bitNot(toUInt64(0))) FROM
(
    SELECT if(number = 0, bitNot(toUInt64(0)), number % toUInt64(4097)) AS k, sum(number + 1) AS s
    FROM numbers(16384) GROUP BY k
);

SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1;

-- The count-first pass picks a unique winner before the merge computes its sum.
SELECT if(number < 16384, number % toUInt64(4097), 41) AS k, count() AS c, sum(number)
FROM numbers(16500) GROUP BY k ORDER BY c DESC LIMIT 1;

-- Rank the final sums across a partially filled last bitmap word and the separate `NULL` group.
SELECT nullIf(number % toUInt64(65537), 65535) AS k, sum(number) AS s
FROM numbers(131074) GROUP BY k ORDER BY s DESC LIMIT 3;

-- Equal sums at the cutoff leave the choice of winners to the second sort key.
SELECT number % toUInt64(65537) AS k, sum(intDiv(k, 512)) AS s
FROM numbers(131074) GROUP BY k ORDER BY s ASC, k DESC LIMIT 3;
