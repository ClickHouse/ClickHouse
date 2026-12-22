-- Tags: no-random-settings
-- With a spill level set, a re-merge at the lowered threshold must fit the level itself, not the level plus the block a
-- spill merges: that block is much smaller than its estimate from the chunks here (base peak: 139.0 MiB).
CREATE TABLE repro_remerge_spill ENGINE = Memory AS
SELECT number FROM numbers(2000000)
SETTINGS max_threads = 1, max_block_size = 8192;

SELECT count(), sum(k), sum(length(s))
FROM
(
    WITH number % 8192 AS pos, intDiv(number, 8192) AS b,
         b < 20 AND pos < 50 AS wide
    SELECT if(wide, 1000 + b * 50 + pos,
              if(b = 54 AND pos < 1000, pos, 1000000 + number)) AS k,
           repeat('x', if(wide, 20480, 1024)) AS s
    FROM repro_remerge_spill
    WHERE arrayElement(
        (SELECT groupArray(toUInt256(number)) FROM numbers(1000000)),
        number % 1000000 + 1) != 9223372036854775807
    ORDER BY k, s LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 65536,
    max_bytes_before_remerge_sort = '600Mi',
    max_bytes_before_external_sort = '90Mi', max_bytes_ratio_before_external_sort = 0,
    prefer_external_sort_block_bytes = '64Mi',
    max_untracked_memory = 1, max_memory_usage = '150Mi';

DROP TABLE repro_remerge_spill;
