-- Tags: no-random-settings
-- The rows the re-merge keeps are the widest ones here. The lowered threshold must still let every re-merge pay off:
-- otherwise re-merging is switched off after the first step and the query exceeds max_memory_usage.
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
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '40Mi';
