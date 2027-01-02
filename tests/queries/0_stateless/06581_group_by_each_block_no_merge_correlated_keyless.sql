-- `group_by_each_block_no_merge` is off for an aggregation without keys. The decorrelation of a subquery adds the
-- correlated columns as hidden keys to such an aggregation, and the mode must stay off there: one exact count per outer row.

SET enable_analyzer = 1;

SELECT o.number, s.c
FROM numbers(2) AS o
INNER JOIN LATERAL
(
    SELECT count() AS c
    FROM numbers(100) AS n
    WHERE n.number % 2 = o.number
) AS s ON true
ORDER BY o.number, s.c
SETTINGS enable_lateral_join = 1,
    group_by_each_block_no_merge = 1,
    max_threads = 1, max_block_size = 10,
    join_algorithm = 'hash', query_plan_join_swap_table = 0,
    enable_join_runtime_filters = 0,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    max_joined_block_size_rows = 10;

SELECT o.number, (SELECT count() FROM numbers(100) AS n WHERE n.number % 2 = o.number) AS c
FROM numbers(2) AS o
ORDER BY o.number
SETTINGS allow_experimental_correlated_subqueries = 1,
    group_by_each_block_no_merge = 1,
    max_threads = 1, max_block_size = 10;
