SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1,
    adaptive_aggregator_freeze_threshold = 8192, adaptive_aggregator_freeze_threshold_bytes = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    collect_hash_table_stats_during_aggregation = 0, query_plan_enable_optimizations = 1,
    query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1, exact_rows_before_limit = 0;

-- Only four groups repeat. The first two are in the frozen table and the last two
-- are staged. Each pair differs only in the last byte of a nine-byte packed key.
-- All other groups tie at the cutoff, so check only the groups above it.
SELECT * FROM
(
    SELECT intDiv(k, 2) AS a, toUInt8(k % 2) AS b, count() AS c, sum(number) AS s
    FROM
    (
        SELECT number, if(number < 5000000, number, (number % 2) + if(number < 5000004, 0, 4999998)) AS k
        FROM numbers(5000010)
    )
    GROUP BY a, b ORDER BY c DESC LIMIT 10
)
WHERE c > 1 ORDER BY a, b;
