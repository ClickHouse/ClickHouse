-- https://github.com/ClickHouse/ClickHouse/issues/56036
-- The inner lambda gets four strings for each of the 64 constants of every row: 16.7 million strings for the block.

SELECT sum(length(arrayFilter(x -> arrayExists(y -> position(y, x) > 0, [c0, c1, c2, c3]), arrayMap(i -> toString(1205 + i), range(64)))))
FROM
(
    SELECT
        repeat(toString(number), 8) AS c0,
        repeat(toString(number + 1), 8) AS c1,
        repeat(toString(number + 2), 8) AS c2,
        repeat(toString(number + 3), 8) AS c3
    FROM numbers(65536)
)
SETTINGS max_threads = 1, max_block_size = 65536, max_memory_usage = '600M', enable_lazy_columns_replication = 1;
