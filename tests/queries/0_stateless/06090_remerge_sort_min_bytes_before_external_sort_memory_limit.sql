-- Tags: no-random-settings
-- `min_bytes_before_external_sort` brings the spill earlier than `max_bytes_before_external_sort`: a re-merge at the
-- lowered threshold must fit the memory the sort keeps before that spill, not the memory the larger limit allows. The
-- rows it would keep are provisional wide winners; narrower ones replace them before the spill (base peak: 128.8 MiB).
SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH
        number % 8192 AS pos,
        intDiv(number, 8192) AS b,
        b < 20 AND pos < 50 AS wide
    SELECT
        if(wide, 1000 + b * 50 + pos,
           if(b = 54 AND pos < 1000, pos, 1000000 + number)) AS k,
        repeat('x', if(wide, 20480, 1024)) AS s
    FROM numbers(2000000)
    WHERE arrayElement((SELECT groupArray(toUInt256(number)) FROM numbers(1000000)), number % 1000000 + 1) != 9223372036854775807
    ORDER BY k, s
    LIMIT 1000
)
SETTINGS
    max_threads = 1,
    max_block_size = 8192,
    max_bytes_before_remerge_sort = '600Mi',
    max_bytes_before_external_sort = '1Gi',
    max_bytes_ratio_before_external_sort = 0.6666667,
    min_bytes_before_external_sort = '90Mi',
    max_untracked_memory = 1,
    max_memory_usage = '150Mi';
