-- Tags: no-random-settings
-- The lowered re-merge waits while its result would not fit what the query may still allocate: a short sort ends
-- below the threshold, and its early wide winners are replaced later by narrow rows.
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH number % 8192 AS pos, intDiv(number, 8192) AS b, b < 4 AND pos < 200 AS wide
    SELECT if(wide, 1000 + b * 200 + pos, if(b = 30 AND pos < 1000, pos, 1000000 + number)) AS k,
           repeat('x', if(wide, 8000, 256)) AS s
    FROM numbers(253952)
    ORDER BY k, s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192,
    max_bytes_before_remerge_sort = '64Mi', max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_untracked_memory = 1, max_memory_usage = '26Mi';
