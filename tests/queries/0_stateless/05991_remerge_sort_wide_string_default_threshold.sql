-- Tags: no-random-settings
-- The default `max_bytes_before_remerge_sort` must let the re-merge bound the memory of a `LIMIT` sort over wide strings
-- (the blocks are larger than `LIMIT`).
SET max_threads = 1, max_block_size = 8192, max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0, max_memory_usage = '250Mi';

SELECT count(), sum(k)
FROM
(
    SELECT k, s
    FROM (SELECT sipHash64(number) AS k, leftPad(toString(number), 1049, 'x') AS s FROM numbers(4000000))
    ORDER BY k, s
    LIMIT 1000
);
