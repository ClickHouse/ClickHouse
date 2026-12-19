-- Every probe transform of a block nested loop join executes the same join condition concurrently.
-- An adaptive condition is stateful, so each transform has to execute its own instance (a data race under TSan otherwise).

SELECT count()
FROM
    (SELECT number % 101 AS x,
            concat(if(number % 2, 'a', 'b'), toString(number)) AS s
     FROM numbers_mt(200000)) AS l
LEFT JOIN
    (SELECT number + 100 AS y, if(number % 2, 'a', 'b') AS p
     FROM numbers(2)) AS r
ON l.x < r.y AND startsWith(l.s, r.p)
SETTINGS join_algorithm = 'hash', allow_block_nested_loop_join = 1,
         query_plan_join_swap_table = 'false', query_plan_remove_unused_joins = 0,
         max_threads = 4, max_block_size = 8192,
         min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
         compile_expressions = 0, enable_adaptive_short_circuit_lazy_execution = 1;
