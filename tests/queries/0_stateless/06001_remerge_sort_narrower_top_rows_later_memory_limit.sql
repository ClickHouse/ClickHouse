-- Tags: no-random-settings
-- The first re-merge at the lowered threshold keeps wide rows that turn out to be provisional: narrower, better-ranked
-- rows arrive later. That result must not switch the re-merge off: the query has to fit max_memory_usage, as it does on
-- the base commit (peak 16.0 MiB).
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH
        number % 8192 AS pos,
        intDiv(number, 8192) AS b,
        b < 4 AND pos < 200 AS wide
    SELECT
        if(wide, 1000 + b * 200 + pos,
           if(b = 4 AND pos < 1000, pos, 1000000 + number)) AS k,
        repeat('x', if(wide, 8000, 256)) AS s
    FROM numbers(2000000)
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '10Mi',
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_untracked_memory = 1,
    max_memory_usage = '40Mi';
