-- A `UInt16` table takes 64 KiB from the first block. The byte limit must stop the build before the last block.
SELECT count()
FROM numbers(10)
WHERE toUInt16(number) IN
(
    SELECT toUInt16(number + throwIf(number = 100000, 'reached the last row'))
    FROM numbers(100001)
)
SETTINGS enable_adaptive_set = 1, max_threads = 1, max_block_size = 1000, enable_add_distinct_to_in_subqueries = 0,
         max_bytes_in_set = 32768, set_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
