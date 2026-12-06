-- With the statistics of a previous run, on x86 hosts with at most 4 logical CPUs per stream (64 here), the radix route
-- writes the keys by whole cache lines, also while it spills. Three runs: the first run routes too unevenly for its
-- statistics to open it. Elsewhere this checks the ordinary routing.

SET max_threads = 16, max_block_size = 65536, optimize_uniq_exact_radix_partitioning = 1,
    collect_hash_table_stats_during_aggregation = 1, max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0, max_rows_to_read = 0;

SELECT uniqExact(number) FROM numbers_mt(24000000);
SELECT uniqExact(number) FROM numbers_mt(24000000);
SELECT uniqExact(number) FROM numbers_mt(24000000);
SELECT uniqExact(number) FROM numbers_mt(24000000) SETTINGS max_bytes_before_external_group_by = '64Mi';

SELECT uniqExact(toUInt32(number)) FROM numbers_mt(24000000);
SELECT uniqExact(toUInt32(number)) FROM numbers_mt(24000000);
SELECT uniqExact(toUInt32(number)) FROM numbers_mt(24000000);
