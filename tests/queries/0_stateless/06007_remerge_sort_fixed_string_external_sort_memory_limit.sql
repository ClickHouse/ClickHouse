-- Tags: no-random-settings
-- `FixedString` rows with external sorting: a re-merge at the lowered threshold reserves its input rows, and must not
-- be made where the base only spills.
SELECT count(), sum(k), sum(length(s))
FROM
(
    SELECT sipHash64(number) AS k, toFixedString(toString(number), 8192) AS s
    FROM numbers(57344)
    WHERE number % 10 = 0
    ORDER BY k, s
    LIMIT 600
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = '60Mi',
    max_bytes_before_external_sort = '50Mi', max_bytes_ratio_before_external_sort = 0,
    prefer_external_sort_block_bytes = '8Mi', max_memory_usage = '70Mi', max_untracked_memory = 1;
