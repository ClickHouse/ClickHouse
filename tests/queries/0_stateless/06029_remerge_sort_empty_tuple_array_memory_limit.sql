-- Tags: no-random-settings
-- A top row with an array of fifty million empty `Tuple`s: its elements take no bytes, so counting them one by one
-- takes time that no byte limit stops. They are counted by the offsets of the array, and the re-merges at the lowered
-- threshold keep the memory bounded (base peak: 22.1 MiB).
SELECT count(), sum(k), sum(length(a)), sum(length(s))
FROM
(
    SELECT
        bitXor(number, 8191) AS k,
        arrayResize(CAST([], 'Array(Tuple())'), if(k = 0, 50000000, 0)) AS a,
        repeat('x', 256 + number % 2) AS s
    FROM numbers(2000000)
    ORDER BY k, s, a
    LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = '16Mi',
    max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '14Mi', max_untracked_memory = 1;

-- The same with arrays nested in arrays: counted by their offsets too.
SELECT count(), sum(k), sum(length(a)), sum(length(s))
FROM
(
    SELECT
        bitXor(number, 8191) AS k,
        arrayMap(x -> arrayMap(y -> toString(number % 10 * y), range(toUInt32(x))), range(toUInt32(number % 5))) AS a,
        repeat('x', 256 + number % 2) AS s
    FROM numbers(2000000)
    ORDER BY k, s, a
    LIMIT 1000
)
SETTINGS max_threads = 1, max_block_size = 8192, max_bytes_before_remerge_sort = '16Mi',
    max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0,
    max_memory_usage = '14Mi', max_untracked_memory = 1;
