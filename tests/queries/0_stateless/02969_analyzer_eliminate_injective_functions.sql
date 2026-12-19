SET optimize_injective_functions_inside_uniq = 1;
SET optimize_injective_functions_in_group_by = 1;
SET optimize_aggregators_of_group_by_keys = 1;
-- `toString` of a string would be removed before the optimizations that the test is about.
SET optimize_redundant_conversions = 0;

EXPLAIN QUERY TREE
SELECT toString(toString(number + 1)) as val, count()
FROM numbers(2)
GROUP BY val
ORDER BY val;

SELECT toString(toString(number + 1)) as val, count()
FROM numbers(2)
GROUP BY ALL
ORDER BY val;

EXPLAIN QUERY TREE
SELECT toString(toString(number + 1)) as val, count()
FROM numbers(2)
GROUP BY ALL
ORDER BY val;

SELECT 'CHECK WITH TOTALS';

EXPLAIN QUERY TREE
SELECT toString(toString(number + 1)) as val, count()
FROM numbers(2)
GROUP BY val WITH TOTALS
ORDER BY val;

SELECT toString(toString(number + 1)) as val, count()
FROM numbers(2)
GROUP BY val WITH TOTALS
ORDER BY val;
