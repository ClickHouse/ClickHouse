-- Tags: no-random-settings
-- The wide rows the re-merge keeps are most of the bytes when the lowered threshold is first crossed: the re-merge
-- does not pay off then. Narrower rows arrive later and it pays off: it has to be decided again (base peak: 47.9 MiB).
SELECT count(), sum(k), sum(length(s))
FROM
(
    SELECT number AS k, repeat('x', if(number < 1024, 4096, 100)) AS s
    FROM numbers(3276800)
    ORDER BY k, s
    LIMIT 1024
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '30Mi',
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_untracked_memory = 1,
    max_memory_usage = '30Mi';
