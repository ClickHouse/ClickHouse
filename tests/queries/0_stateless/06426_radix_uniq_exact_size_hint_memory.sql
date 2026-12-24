-- The statistics of the first run must not make the same query fail under a memory limit that the first run fits in.
-- The first run takes about 25 MiB. Without the deduplication of the repeated values, it would be about 110 MiB.

SET max_threads = 1, optimize_uniq_exact_radix_partitioning = 1, collect_hash_table_stats_during_aggregation = 1,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = '64Mi';

SELECT uniqExact(intDiv(number, 700000) * 50000 + number % 50000) FROM numbers(14000000);
SELECT uniqExact(intDiv(number, 700000) * 50000 + number % 50000) FROM numbers(14000000);
