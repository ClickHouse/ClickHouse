-- length of an arrayFilter group by key reads the key after aggregation, not the array

SET optimize_rewrite_array_filter_length_to_array_count = 1;

SELECT arrayFilter(x -> x > 1, [number, 2]) AS k, length(k), count() FROM numbers(3) GROUP BY k HAVING length(k) > 1;
SELECT arraySort(groupArray(l)) FROM (SELECT arrayFilter(x -> x > 1, [number, 2]) AS k, number, length(k) AS l FROM numbers(3) GROUP BY ROLLUP(k, number));

-- before aggregation the rewrite still applies
SELECT countIf(explain LIKE '%WHERE greater(arrayCount(%'), countIf(explain LIKE '%HAVING greater(length(arrayFilter(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT arrayFilter(x -> x > 1, [number, 2]) AS k, count() FROM numbers(3) WHERE length(k) > 0 GROUP BY k HAVING length(k) > 1);
