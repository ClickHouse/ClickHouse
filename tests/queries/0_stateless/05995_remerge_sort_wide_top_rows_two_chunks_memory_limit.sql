-- Tags: no-random-settings
-- The wide rows the re-merge keeps arrive in two chunks: the re-merge at the lowered threshold does not pay off and
-- the full threshold comes back. The re-merge that follows must count the kept chunk, otherwise the query needs more
-- memory than before the threshold was lowered (the base commit peaks at 30.6 MiB).
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH
        number % 8192 AS pos,
        intDiv(number, 8192) AS b,
        b < 2 AND pos < 500 AS wide
    SELECT
        if(wide, b * 500 + pos, number + 1000) AS k,
        repeat('x', if(wide, 8000, 256)) AS s
    FROM numbers(589824)
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '18Mi',
    remerge_sort_lowered_memory_bytes_ratio = 2,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_untracked_memory = 1,
    max_memory_usage = '33Mi';
