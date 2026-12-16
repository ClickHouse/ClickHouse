-- rows replicated by ARRAY JOIN stay sorted for DISTINCT and LIMIT BY above it
SET optimize_distinct_in_order = 1, optimize_read_in_order = 1;

SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT DISTINCT arrayJoin([1, 2]) AS x, a FROM (SELECT number AS a FROM numbers(5) ORDER BY a)) WHERE explain ILIKE '%DistinctSortedStreamTransform%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT DISTINCT x, a FROM (SELECT number AS a, [1, 2] AS arr FROM numbers(5) ORDER BY a) ARRAY JOIN arr AS x) WHERE explain ILIKE '%DistinctSortedStreamTransform%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT arrayJoin([1, 2]) AS x, a FROM (SELECT number AS a FROM numbers(5) ORDER BY a) LIMIT 1 BY a) WHERE explain ILIKE '%LimitBySortedStreamTransform%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT x, a FROM (SELECT number AS a, [1, 2] AS arr FROM numbers(5) ORDER BY a) ARRAY JOIN arr AS x LIMIT 1 BY a) WHERE explain ILIKE '%LimitBySortedStreamTransform%';

SELECT DISTINCT arrayJoin([1, 2, 1]) AS x, a FROM (SELECT number % 3 AS a FROM numbers(6) ORDER BY a) ORDER BY a, x;
SELECT x, a FROM (SELECT number % 3 AS a, [1, 2] AS arr FROM numbers(6) ORDER BY a) ARRAY JOIN arr AS x ORDER BY a, x LIMIT 1 BY a;

-- an expanded column is not sorted, even under the name of a sorted input
SET query_plan_remove_redundant_sorting = 0;
SELECT DISTINCT arrayJoin(a) AS a FROM (SELECT [number % 2, 3 - number] AS a FROM numbers(4) ORDER BY a) ORDER BY a;
SELECT x FROM (SELECT [number % 2, 3 - number] AS arr FROM numbers(4) ORDER BY arr) ARRAY JOIN arr AS x ORDER BY x;
