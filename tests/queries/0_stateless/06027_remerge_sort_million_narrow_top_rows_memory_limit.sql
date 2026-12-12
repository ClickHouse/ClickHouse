-- Tags: no-random-settings
-- A million narrow top rows: finding their bytes must not take memory of its own (8 bytes per measured row were
-- kept until the next re-merge), and need not visit the rows at all (base peak: 38.3 MiB).
SELECT sum(k)
FROM
(
    SELECT toUInt8(255 - intDiv(number, 1100000)) AS k
    FROM numbers(11000000)
    ORDER BY k
    LIMIT 1000000
)
SETTINGS max_threads = 1, max_block_size = 1100000, max_bytes_before_remerge_sort = '8Mi',
    max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '42Mi', max_untracked_memory = 1;
