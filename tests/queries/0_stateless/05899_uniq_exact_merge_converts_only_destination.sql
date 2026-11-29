-- The per-thread uniqExact states of a large group are merged on the pool: the destination is converted to two-level,
-- the other states are merged as they are. Group 0 is large, every other group holds one row.

SET max_threads_min_free_memory_per_thread = 0;

-- All states single-level, more than 6000 values on average.
SELECT k = 0 AS hot, count(), sum(u), sum(c)
FROM (SELECT k, uniqExact(n) AS u, count() AS c FROM (SELECT if(number < 600000, 0, number) AS k, number AS n FROM numbers_mt(1000000)) GROUP BY k)
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 32, max_block_size = 4096,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- Mixed levels: the state of the thread that reads the last block is two-level, the destination is single-level ...
SELECT k = 0 AS hot, count(), sum(u), sum(c)
FROM (SELECT k, uniqExact(n) AS u, count() AS c FROM (SELECT if(number >= 917504 OR number % 64 = 0, 0, number) AS k, number AS n FROM numbers_mt(1048576)) GROUP BY k)
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 16, max_block_size = 131072,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- ... and two-level.
SELECT k = 0 AS hot, count(), sum(u), sum(c)
FROM
(
    SELECT k, uniqExact(n) AS u, count() AS c
    FROM (SELECT multiIf(number < 1048576 AND number % 2 = 0, 0, number < 1048576, number + 1000, number % 64 = 0, 0, number % 1000 + 1) AS k, number AS n FROM numbers_mt(2097152))
    GROUP BY k
)
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 16, max_block_size = 262144,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- Combinators and variadic uniqExact.
SELECT k = 0 AS hot, count(), sum(i), sum(z), sum(d), sum(v)
FROM
(
    SELECT k, uniqExactIf(n, n % 3 != 0) AS i, uniqExact(nullIf(n, 7)) AS z, count(DISTINCT n) AS d, uniqExact(n, intDiv(n, 2)) AS v
    FROM (SELECT if(number < 600000, 0, number) AS k, number AS n FROM numbers_mt(1000000))
    GROUP BY k
)
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 32, max_block_size = 4096,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- GROUPING SETS: a source state is merged into several destinations.
SELECT k = 0 AS hot, count(), sum(u), sum(c)
FROM (SELECT k, uniqExact(n) AS u, count() AS c FROM (SELECT if(number < 600000, 0, number) AS k, number AS n FROM numbers_mt(1000000)) GROUP BY GROUPING SETS ((k), ()))
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 32, max_block_size = 4096,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- Without keys: the states of the threads, then the states of the streams.
SELECT uniqExact(number) FROM numbers_mt(600000)
SETTINGS max_threads = 32, max_block_size = 4096, optimize_uniq_exact_radix_partitioning = 0;

SELECT uniqExact(number + shardNum() * 1000000) FROM remote('127.0.0.{1,2,3}', numbers(60000))
SETTINGS max_threads = 4, optimize_uniq_exact_radix_partitioning = 0;

-- -ForEach with arrays of different lengths: a state may be shorter than the others.
SELECT uniqExactForEach(if(number >= 800000, [number, number + 1000000], [number])) FROM numbers_mt(1000000)
SETTINGS max_threads = 32, max_block_size = 4096, optimize_uniq_exact_radix_partitioning = 0;

-- One thread: nothing is merged.
SELECT k = 0 AS hot, count(), sum(u), sum(c)
FROM (SELECT k, uniqExact(n) AS u, count() AS c FROM (SELECT if(number < 600000, 0, number) AS k, number AS n FROM numbers_mt(1000000)) GROUP BY k)
GROUP BY hot ORDER BY hot
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 4096, max_threads = 1, max_block_size = 4096,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
