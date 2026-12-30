-- A lambda used by two expressions is computed once. When one of them is needed by `ORDER BY` and the other one is executed after
-- the sorting, the lambda column is sorted too, and its captured columns can be lazily replicated by `JOIN` or `ARRAY JOIN`.

SET enable_analyzer = 1, max_threads = 8, max_block_size = 1024, max_joined_block_size_rows = 65409;
SET enable_lazy_columns_replication = 1, query_plan_execute_functions_after_sorting = 1;
SET query_plan_max_limit_for_join_lazy_indexing = 1000, query_plan_min_columns_for_join_lazy_indexing = 3;
SET query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0, join_algorithm = 'hash';
SET enable_join_runtime_filters = 0;
-- A lambda column cannot be spilled to disk.
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;

SELECT 'JOIN, UInt64 capture';
SELECT l.id AS id, arraySum(x -> l.v + x, r.arr) % 1013 AS o, arrayMap(x -> l.v + x, r.arr) AS f
FROM (SELECT number AS id, number % 200 AS k, toString(number) AS s, number * 1000 AS v FROM numbers_mt(20000)) AS l
INNER JOIN (SELECT number AS k, [number, 7] AS arr FROM numbers(100)) AS r ON l.k = r.k
ORDER BY o, id
LIMIT 5;

SELECT 'JOIN, String capture';
SELECT l.id AS id, r.n AS n, cityHash64(arrayCount(x -> x != l.b, l.arr), l.id, r.n) AS o, arrayFilter(x -> x != l.b, l.arr) AS f
FROM (SELECT number AS id, number % 100 AS k, repeat(toString(id), 20) AS b, [toString(id), 'abc'] AS arr FROM numbers_mt(20000)) AS l
INNER JOIN (SELECT number % 100 AS k, number AS n FROM numbers(1000)) AS r ON l.k = r.k
ORDER BY o
LIMIT 5;

SELECT 'ARRAY JOIN, String and UInt8 captures';
SELECT id, j, cityHash64(arrayCount(x -> x != b AND length(x) != j, arr), id, j) AS o, arrayFilter(x -> x != b AND length(x) != j, arr) AS f
FROM (SELECT number AS id, repeat(toString(number), 20) AS b, [toString(number), 'abc'] AS arr, range(10) AS a FROM numbers_mt(20000))
ARRAY JOIN a AS j
ORDER BY o
LIMIT 5;

SELECT 'Replicated and regular captures in one sorting';
SELECT id, j, cityHash64(arrayCount(x -> x != b AND length(x) != j, arr), id, j) AS o, arrayFilter(x -> x != b AND length(x) != j, arr) AS f
FROM
(
    SELECT id, b, arr, j
    FROM (SELECT number AS id, repeat(toString(number), 20) AS b, [toString(number), 'abc'] AS arr, range(10) AS a FROM numbers_mt(20000))
    ARRAY JOIN a AS j
    UNION ALL
    SELECT number + 1000000 AS id, repeat(toString(number), 20) AS b, [toString(number), 'def'] AS arr, 1::UInt8 AS j
    FROM numbers_mt(200000)
)
ORDER BY o
LIMIT 10
-- Otherwise both expressions are executed inside the branches of `UNION ALL`, before the sorting.
SETTINGS query_plan_lift_up_union = 0;

-- Here the lambda is sorted only in the versions that share it between `WHERE` and `SELECT` (26.8 - 26.12).
SELECT 'Lambda in WHERE and SELECT';
SELECT l.id AS id, arrayFilter(x -> x != l.s, r.arr) AS f
FROM (SELECT number AS id, number % 200 AS k, toString(number) AS s FROM numbers_mt(20000)) AS l
INNER JOIN (SELECT number AS k, [toString(number), 'abc'] AS arr FROM numbers(100)) AS r ON l.k = r.k
WHERE arrayExists(x -> x != l.s, r.arr)
ORDER BY cityHash64(l.id)
LIMIT 5;
