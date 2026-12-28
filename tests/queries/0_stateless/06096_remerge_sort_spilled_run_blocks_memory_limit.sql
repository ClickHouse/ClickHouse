-- Tags: no-random-settings
-- A spilled run of `limit` rows goes in one block, as without the lowering: in two, the final merge kept more file buffers.
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH number % 8192 AS pos, intDiv(number, 8192) AS b, b < 5 AND pos < 250 AS wide
    SELECT if(wide, 1000 + b * 250 + pos, if(b = 8 AND pos < 1000, pos, number + 100000000)) AS k,
           repeat('x', if(wide, 1983, 1024)) AS s
    FROM numbers(884736)
    ORDER BY k, s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = '30Mi',
    max_bytes_before_external_sort = '8Mi', prefer_external_sort_block_bytes = '64Mi',
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '33Mi', max_untracked_memory = 1;
