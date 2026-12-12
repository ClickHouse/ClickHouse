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

-- 500000 keys are a bit below the fill limit of the buckets on average, so a few buckets reach it first.
-- Only these buckets must grow, not all of them: otherwise the table crosses the threshold of external aggregation
-- and is spilled again and again, which exceeds the limit on the temporary data.
SELECT count(), sum(s)
FROM
(
    SELECT toLowCardinality(cityHash64(number % 500000)) AS k, sum(number) AS s
    FROM numbers(5000000)
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_group_by = 33554432, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = 536870912, max_temporary_data_on_disk_size_for_query = 1048576, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;

-- Here the buckets are on average above their fill limit, but those that grow on their own stay below the threshold
-- of external aggregation, while the buckets that grow together would cross it.
SELECT count(), sum(s)
FROM
(
    SELECT toLowCardinality(cityHash64(number % 525000)) AS k, sum(number) AS s
    FROM numbers(2625000)
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_external_group_by = 58720256, max_bytes_ratio_before_external_group_by = 0, max_memory_usage = 1073741824, max_temporary_data_on_disk_size_for_query = 1048576, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;
