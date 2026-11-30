-- The buckets of a two-level hash table of `Aggregator` grow together into one memory area.
-- That must not make external aggregation fail under a memory limit that independent growth of the buckets fits into:
-- the peak memory usage is about 78 MiB with independent growth and was about 88 MiB when all buckets grew at once.

SELECT count(), sum(s)
FROM
(
    SELECT toLowCardinality(number) AS k, sum(number) AS s
    FROM numbers(600000)
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_group_by = 33554432, max_memory_usage = 88080384, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;

SELECT count(), sum(s)
FROM
(
    SELECT number AS k, sum(number) AS s
    FROM numbers(600000)
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_group_by = 33554432, max_memory_usage = 88080384, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000, enable_adaptive_aggregator = 0;
