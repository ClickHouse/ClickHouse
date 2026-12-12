-- Tags: no-random-settings
-- `LIMIT 1`: the last kept row saved for the lowered threshold shares the column of its one-row chunk, and must not
-- outlive the re-merge.
SELECT count(), sum(k), sum(length(s))
FROM
(
    SELECT number AS k, repeat('xxxxxxxxxxxxxxxx', if(number = 0, 524288, if(number < 8192, 0, 128))) AS s
    FROM numbers(196608)
    ORDER BY k, s
    LIMIT 1
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = '100Mi',
    max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '52Mi', max_untracked_memory = 1;
