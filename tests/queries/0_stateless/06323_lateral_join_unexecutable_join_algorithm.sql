-- Random settings limits: query_plan_merge_filter_into_join_condition=(1, 1)

-- A LATERAL JOIN built without the in-memory buffer is a key join on the correlated columns,
-- so a `join_algorithm` list that cannot execute it falls back to the hash join.

SET allow_experimental_lateral_join = 1;

SELECT '-- LEFT, direct, no buffer';
SELECT o.number, l.c
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct', correlated_subqueries_use_in_memory_buffer = 0;

SELECT '-- INNER, direct, no buffer';
SELECT o.number, l.c
FROM numbers(3) AS o
INNER JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct', correlated_subqueries_use_in_memory_buffer = 0;

SELECT '-- several rows per outer row, inequality, no buffer';
SELECT o.number, l.x
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT i.number AS x FROM numbers(3) AS i WHERE i.number <= o.number) AS l ON true
ORDER BY o.number, l.x
SETTINGS join_algorithm = 'inequality', correlated_subqueries_use_in_memory_buffer = 0;

SELECT '-- LEFT, direct, left layout';
SELECT o.number, l.c
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct', correlated_subqueries_default_join_kind = 'left';

SELECT '-- INNER, inequality, left layout';
SELECT o.number, l.c
FROM numbers(3) AS o
INNER JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'inequality', correlated_subqueries_default_join_kind = 'left';

SELECT '-- LEFT, direct, default buffer';
SELECT o.number, l.c
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT count() AS c FROM numbers(2) AS i WHERE i.number = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct';

SELECT '-- an executable list is kept';
SELECT count() > 0
FROM
(
    EXPLAIN actions = 1
    SELECT o.number, l.x
    FROM numbers(3) AS o
    LEFT JOIN LATERAL (SELECT i.number AS x FROM numbers(3) AS i WHERE i.number <= o.number) AS l ON true
)
WHERE explain ILIKE '%Algorithm: FullSortingMergeJoin%'
SETTINGS join_algorithm = 'full_sorting_merge', correlated_subqueries_use_in_memory_buffer = 0;

-- The join that evaluates a correlated expression becomes a key join when the subquery's filter is merged into it,
-- also with the default buffer and for correlated subqueries outside LATERAL.

SELECT '-- correlated expression, LATERAL, direct';
SELECT o.number, l.x
FROM numbers(3) AS o
LEFT JOIN LATERAL (SELECT i.number AS x FROM numbers(3) AS i WHERE i.number + 1 = o.number) AS l ON true
ORDER BY o.number
SETTINGS join_algorithm = 'direct';

SELECT '-- correlated expression, EXISTS, direct';
SELECT o.number FROM numbers(3) AS o
WHERE EXISTS (SELECT 1 FROM numbers(3) AS i WHERE i.number + 1 = o.number)
ORDER BY o.number
SETTINGS join_algorithm = 'direct';

SELECT '-- correlated expression, EXISTS, inequality';
SELECT o.number FROM numbers(3) AS o
WHERE EXISTS (SELECT 1 FROM numbers(3) AS i WHERE i.number + 1 = o.number)
ORDER BY o.number
SETTINGS join_algorithm = 'inequality';

SELECT '-- correlated expression, an executable list is kept';
SELECT count() > 0
FROM
(
    EXPLAIN actions = 1
    SELECT o.number FROM numbers(3) AS o
    WHERE EXISTS (SELECT 1 FROM numbers(3) AS i WHERE i.number + 1 = o.number)
)
WHERE explain ILIKE '%Algorithm: FullSortingMergeJoin%'
SETTINGS join_algorithm = 'full_sorting_merge';
