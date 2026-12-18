SET query_plan_convert_distinct_to_aggregation = 1;
SET force_distinct_to_aggregation = 1;
SET enable_adaptive_aggregator = 1;
SET collect_hash_table_stats_during_aggregation = 0;
SET adaptive_aggregator_freeze_threshold = 0;
SET adaptive_aggregator_freeze_threshold_bytes = 0;
SET max_threads = 1;
SET max_block_size = 10000;
SET distinct_overflow_mode = 'throw';
SET max_bytes_in_distinct = 0;
SET max_rows_in_distinct = 500;

-- At one thread `UNION DISTINCT` has no preliminary set that could throw before aggregation.
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0, countIf(explain LIKE '%DistinctTransform%')
FROM (EXPLAIN PIPELINE SELECT number FROM numbers(10000) UNION DISTINCT SELECT number FROM numbers(10000));

-- Each producer exceeds the row limit in its first block, before the exact count at merge time.
SELECT number FROM numbers(10000) UNION DISTINCT SELECT number FROM numbers(10000) FORMAT Null; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
