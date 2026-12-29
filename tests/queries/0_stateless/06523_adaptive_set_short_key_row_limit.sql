-- The first block has all 256 `UInt8` keys. The row limit must stop the build before the last block.
SELECT count()
FROM numbers(10)
WHERE toUInt8(number) IN
(
    SELECT toUInt8(number + throwIf(number = 100000, 'reached the last row'))
    FROM numbers(100001)
)
SETTINGS enable_adaptive_set = 1, max_threads = 1, max_block_size = 1000, enable_add_distinct_to_in_subqueries = 0,
         max_rows_in_set = 100, set_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
