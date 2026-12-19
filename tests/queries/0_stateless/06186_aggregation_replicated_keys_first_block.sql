-- The first block of a producer looks up the keys of the groups of rows of replicated keys,
-- instead of materializing the replicated key column, which would take about 190 MiB here.

SELECT length(s), sum(x)
FROM
    (SELECT number AS k, concat(repeat('a', 20000), toString(number)) AS s
     FROM numbers(2)) AS l
ALL INNER JOIN
    (SELECT number % 2 AS k, number AS x FROM numbers(10000)) AS r USING k
GROUP BY s ORDER BY sum(x)
SETTINGS max_threads = 1, max_block_size = 10000,
    max_joined_block_size_rows = 10000, max_joined_block_size_bytes = 0,
    max_memory_usage = 100000000, enable_lazy_columns_replication = 1,
    enable_adaptive_aggregator = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;
