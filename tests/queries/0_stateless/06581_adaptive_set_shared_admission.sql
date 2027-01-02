SET enable_adaptive_set = 1, enable_add_distinct_to_in_subqueries = 0;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- The dense range ends at the largest `UInt32`. The single zero lies outside the bitmap.
SELECT countIf((toUInt32(if(number = 320000, 0, 4294967295 - number)) IN
(
    SELECT toUInt32(if(number = 1599999, 0, 4294967295 - number % 300007))
    FROM numbers(1600000)
)) != (number < 300007 OR number = 320000))
FROM numbers(320001) SETTINGS max_threads = 1;

-- Every fourth row carries a unique key. A matching admission tag must never suppress its first copy.
SELECT countIf((number * 1000003 IN
(
    SELECT if(number % 4 = 0, 65537 + intDiv(number, 4), number % 65537) * 1000003
    FROM numbers(1200000)
)) != (number < 365537))
FROM numbers(370000) SETTINGS max_threads = 1;

-- These keys differ only in the highest 64 bits. A hit must compare all the bytes in the bucket.
SELECT countIf((bitShiftLeft(toUInt256(number), 192) IN
(
    SELECT bitShiftLeft(toUInt256(if(number % 4 = 0, 65537 + intDiv(number, 4), number % 65537)), 192)
    FROM numbers_mt(1200000)
)) != (number < 365537))
FROM numbers(370000);
