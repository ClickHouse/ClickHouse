-- The statistics of the first run must not make the same query use much more memory when it runs again: each value is
-- repeated 10 times, close together, so the first run keeps few copies of it and fits into the limit.

SET max_threads = 2, optimize_uniq_exact_radix_partitioning = 1, collect_hash_table_stats_during_aggregation = 1,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = '240Mi';

SELECT uniqExact(intDiv(number, 2000000) * 200000 + number % 200000) FROM numbers_mt(40000000);
SELECT uniqExact(intDiv(number, 2000000) * 200000 + number % 200000) FROM numbers_mt(40000000);
