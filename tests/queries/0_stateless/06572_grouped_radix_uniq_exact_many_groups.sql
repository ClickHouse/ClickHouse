-- The grouped `uniqExact` partitioning supports up to 65536 groups. More groups must keep the ordinary plan,
-- also when the tables of the ordinary aggregation do not show how many groups there are.
SET enable_analyzer = 1, enable_parallel_replicas = 0, max_threads = 2, optimize_uniq_exact_radix_partitioning = 1,
    max_untracked_memory = 0, collect_hash_table_stats_during_aggregation = 1, max_bytes_ratio_before_external_group_by = 0,
    max_bytes_before_external_group_by = 0, max_block_size = 65536,
    max_rows_to_group_by = 0, max_rows_to_read = 0;

-- Each producer sees about half of the 70000 groups. A partitioned run finds all of them and must be remembered,
-- because the next ordinary run measures about 35000 groups per producer again.
SET enable_adaptive_aggregator = 0;
SELECT count(), sum(u) FROM (SELECT toUInt64(intDiv(number, 512)) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k);
SELECT count(), sum(u) FROM (SELECT toUInt64(intDiv(number, 512)) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k);
SELECT count(), sum(u) FROM (SELECT toUInt64(intDiv(number, 512)) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k);
SELECT count() FROM (EXPLAIN PIPELINE SELECT toUInt64(intDiv(number, 512)) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k)
WHERE explain LIKE '%RadixUniqExactBuildTransform%';

-- The adaptive aggregator freezes the table of a producer at a number of keys, which is not the number of groups.
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 16384;
SELECT count(), sum(u) FROM (SELECT toUInt64(intHash64(number) % 70000) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k);
SELECT count() FROM (EXPLAIN PIPELINE SELECT toUInt64(intHash64(number) % 70000) AS k, uniqExact(number) AS u FROM numbers_mt(35840000) GROUP BY k)
WHERE explain LIKE '%RadixUniqExactBuildTransform%';
