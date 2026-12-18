-- Tags: no-random-settings
-- `LIMIT` is below `max_block_size` and the rows are wide strings: the merged block must not look "not lowered" because
-- of its power-of-two capacity, so the re-merge keeps running and the memory stays bounded.
SET max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = 2500000,
    remerge_sort_lowered_memory_bytes_ratio = 2, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '40Mi';

SELECT count(), sum(k)
FROM
(
    SELECT k, s
    FROM (SELECT sipHash64(number) AS k, leftPad(toString(number), 1049, 'x') AS s FROM numbers(2000000))
    ORDER BY k, s
    LIMIT 1000
);
