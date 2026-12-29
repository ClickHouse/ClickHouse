-- The streams repeat keys 1 to 300,000, then pass once through 0 to 1,499,999, then alternate two new keys.
-- The set must keep the single zero and the keys that arrive as the shared cache fills up.

SET enable_adaptive_set = 1, enable_add_distinct_to_in_subqueries = 0;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT countIf((number IN
(
    SELECT multiIf(number < 3000000, number % 300000 + 1,
                   number < 4500000, number % 1500000,
                   toUInt64(number % 2 + 1500000))
    FROM numbers_mt(5000000)
)) != (number <= 1500001))
FROM numbers(1600000);

-- The cache points into the buckets for these 16-byte keys. The last 100,000 pairs occur only
-- once and differ from the repeated pairs only in their second word.
SELECT countIf(((toUInt64(number % 300000), intDiv(number, 300000)) IN
(
    SELECT toUInt64(number % 300000), toUInt64(number >= 2400000)
    FROM numbers_mt(2500000)
)) != (number < 400000))
FROM numbers(500000);

-- After 2.2 million unique keys, repeat a smaller range. Do this twice with disjoint ranges
-- so the second run can replace a full cache. The last 100,000 keys occur only once.
SELECT countIf((number IN
(
    WITH number % 6000000 AS pos
    SELECT intDiv(number, 6000000) * 2500000 + if(pos < 2200000, pos, 2200000 + pos % 300000)
    FROM numbers(12100000)
)) != (number < 5100000))
FROM numbers(5200000)
SETTINGS max_threads = 1;
