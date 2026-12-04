-- Tags: no-random-settings
-- The wide rows the re-merge keeps arrive after earlier re-merges paid off: the re-merge at the lowered threshold does
-- not pay off, and the full threshold comes back. The re-merge that follows must run on the window the unscaled one
-- would have had, otherwise it does not pay off either and the query exceeds max_memory_usage (base peak: 63.6 MiB).
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH
        number % 2000 AS pos,
        intDiv(number, 2000) AS b,
        (b < 2 AND pos < 250) OR (b = 90 AND pos < 500) AS wide
    SELECT
        if(b < 2 AND pos < 250, b * 250 + pos,
           if(b = 90 AND pos < 500, 500 + pos, number + 1000)) AS k,
        repeat('x', if(wide, 16500, 256)) AS s
    FROM numbers(1000000)
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 2000,
    max_bytes_before_remerge_sort = '30Mi',
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_untracked_memory = 1,
    max_memory_usage = '96Mi';
