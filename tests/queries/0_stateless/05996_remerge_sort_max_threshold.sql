-- The scaled re-merge threshold is computed from the `UInt64` setting; its maximum value must not overflow `size_t`.
SELECT number
FROM numbers(9)
ORDER BY bitXor(number, 1) DESC
LIMIT 4
SETTINGS max_threads = 1, max_block_size = 3, max_bytes_before_remerge_sort = 18446744073709551615;
