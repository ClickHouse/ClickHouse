-- Tags: long

-- Every full block is spilled as a separate part with all the 256 buckets. The additional 130 rows make one more part,
-- the last one, where about a half of the buckets are empty. The merge of the parts used to read faster than it passed
-- the merged buckets on, and up to a half of all the data was in memory: 373 MB and 496 MB here, and it is
-- 105 MB and 122 MB without the additional rows.

SET max_threads = 1, max_block_size = 65536, max_bytes_before_external_group_by = 50000000, max_bytes_ratio_before_external_group_by = 0;
SET max_memory_usage = 200000000;

-- The adaptive aggregator merges its spilled data in another way.
SELECT count(), sum(length(arr)), sum(arrayCount(x -> length(x) = 500, arr))
FROM
(
    SELECT k, groupArray(s) AS arr
    FROM (SELECT number % 65536 AS k, repeat('x', 500) AS s FROM numbers(65536 * 32 + 130))
    GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 0;

-- It is not used for a `LowCardinality` key.
SELECT count(), sum(length(arr)), sum(arrayCount(x -> length(x) = 500, arr))
FROM
(
    SELECT k, groupArray(s) AS arr
    FROM (SELECT toLowCardinality(toString(number % 65536)) AS k, repeat('x', 500) AS s FROM numbers(65536 * 32 + 130))
    GROUP BY k
);
