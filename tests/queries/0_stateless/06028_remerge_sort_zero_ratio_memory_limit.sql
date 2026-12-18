-- Tags: no-random-settings
-- A `remerge_sort_lowered_memory_bytes_ratio` of zero: any result pays off, as at the full threshold, so the re-merges
-- at the lowered threshold are made and the memory stays bounded (the default threshold).
SELECT count(), sum(k)
FROM
(
    SELECT k, s
    FROM (SELECT sipHash64(number) AS k, leftPad(toString(number), 1049, 'x') AS s FROM numbers(4000000))
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192, remerge_sort_lowered_memory_bytes_ratio = 0,
    max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0, max_memory_usage = '250Mi';
