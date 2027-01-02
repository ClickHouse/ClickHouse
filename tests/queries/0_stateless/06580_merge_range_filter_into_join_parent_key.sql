-- A range merged from `WHERE` into a join must not let reordering evaluate the condition of the join above it
-- on the rows that the range rejects: the `Filter` it replaced was the boundary between the two joins.

SET enable_analyzer = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_optimize_join_order_limit = 3;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET max_threads = 1;

SELECT 'A stateful key in the parent join';
SELECT groupArraySorted(100)((j.lid, z.id))
FROM
(
    SELECT l.id AS lid, l.k AS k
    FROM values('id UInt8, k Int64, x Int64', (1, 0, 0), (2, 0, 1), (3, 0, 2), (4, 0, 3)) AS l
    INNER JOIN values('k Int64, x Int64', (0, 0)) AS r ON l.k = r.k
    WHERE l.x > r.x
) AS j
INNER JOIN values('id UInt8, k Int64', (21, 0), (22, 1), (23, 2)) AS z
    ON j.k + rowNumberInAllBlocks() = z.k;

SELECT 'A key that throws on the rows the range rejects';
SELECT count()
FROM
(
    SELECT l.s AS s
    FROM values('s String, k Int64, x Int64', ('bad', 1, 0), ('1', 1, 2)) AS l
    INNER JOIN values('k Int64, x Int64', (1, 1)) AS r ON l.k = r.k
    WHERE l.x > r.x
) AS j
INNER JOIN values('k Int64', (1)) AS z ON toInt64(j.s) = z.k;

SELECT 'A plain key in the parent join still lets the joins be reordered together';
SELECT count()
FROM
(
    SELECT l.s AS s, l.k AS k
    FROM values('s String, k Int64, x Int64', ('bad', 1, 0), ('1', 1, 2)) AS l
    INNER JOIN values('k Int64, x Int64', (1, 1)) AS r ON l.k = r.k
    WHERE l.x > r.x
) AS j
INNER JOIN values('k Int64', (1)) AS z ON j.k = z.k;
