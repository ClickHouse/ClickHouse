-- `remerge_sort_lowered_memory_bytes_ratio` is an unrestricted float. The lower bound of the lowered threshold and the
-- window a fallback waits for multiply by it; a negative or huge value must not be converted to `size_t` as it is
-- (undefined behaviour, visible under UBSan).
SELECT number
FROM numbers(9)
ORDER BY bitXor(number, 1) DESC
LIMIT 1
SETTINGS max_threads = 1, max_block_size = 3, remerge_sort_lowered_memory_bytes_ratio = -1;

SELECT number
FROM numbers(9)
ORDER BY bitXor(number, 1) DESC
LIMIT 1
SETTINGS max_threads = 1, max_block_size = 3, remerge_sort_lowered_memory_bytes_ratio = 1e30;

-- The same with re-merges that do not pay off: the window a fallback waits for is `ratio` times the kept chunk.
SELECT count(), sum(k), sum(length(s))
FROM
(
    SELECT
        bitXor(number, 8191) AS k,
        repeat('x', if(k < 1000, 4096, 256)) AS s
    FROM numbers(2000000)
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '16Mi',
    remerge_sort_lowered_memory_bytes_ratio = 1e30,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '1Gi';

SELECT count(), sum(k), sum(length(s))
FROM
(
    SELECT
        bitXor(number, 8191) AS k,
        repeat('x', if(k < 1000, 4096, 256)) AS s
    FROM numbers(2000000)
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '16Mi',
    remerge_sort_lowered_memory_bytes_ratio = -1,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '1Gi';
