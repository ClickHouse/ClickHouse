-- With `group_by_use_nulls`, the matchers inside an argument that becomes an implicit lambda
-- (free placeholders or a composition) belong to the body of the lambda, as with an explicit lambda.

SET enable_analyzer = 1;

SELECT arrayMap(tuple(_1, _1.*), [(number,)])
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT arrayMap(_1 -> tuple(_1, _1.*), [(number,)])
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT arrayMap(tuple(_1, _1.*), [(number,)])
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;
