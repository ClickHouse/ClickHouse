-- an or of like conditions that are group by keys reads the keys after aggregation, not the string

SET optimize_or_like_chain = 1;
-- The default, the chain below has 4 substrings.
SET optimize_or_like_chain_min_substrings = 4;

SELECT s LIKE '%a%' AS k1, s LIKE '%b%' AS k2, s LIKE '%c%' AS k3, s LIKE '%d%' AS k4, k1 OR k2 OR k3 OR k4, count()
FROM (SELECT arrayJoin(['abc', 'xyz']) AS s) GROUP BY k1, k2, k3, k4 HAVING k1 OR k2 OR k3 OR k4;

SELECT count() FROM (SELECT s LIKE '%a%' AS k1, s LIKE '%b%' AS k2, s LIKE '%c%' AS k3, s LIKE '%d%' AS k4
FROM (SELECT arrayJoin(['abc', 'xyz']) AS s) GROUP BY k1, k2, k3, k4, s WITH ROLLUP HAVING k1 OR k2 OR k3 OR k4);

-- before aggregation the rewrite still applies
SELECT count() FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT s LIKE '%a%' AS k1, s LIKE '%b%' AS k2, s LIKE '%c%' AS k3, s LIKE '%d%' AS k4, count()
FROM (SELECT arrayJoin(['abc', 'xyz']) AS s) WHERE k1 OR k2 OR k3 OR k4 GROUP BY k1, k2, k3, k4 HAVING k1 OR k2 OR k3 OR k4)
WHERE explain LIKE '%function_name: multiSearchAny,%';
