-- A qualified matcher expanding a tuple alias of the same query, whose expression contains a lambda, an IN subquery
-- or an IN table, in a query with a JOIN and join_use_nulls = 1. The trailing columns are the explicit elements.

SET join_use_nulls = 1;

SELECT tuple(arrayMap(x -> x + 1, [1])) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 2 AS b) AS r ON 1 = 1;
SELECT arrayMap(x -> x, [tuple(l.a)]) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 1 AS a) AS r ON l.a = r.a;
SELECT tuple(arrayMap(x -> x + r.a, [l.a])) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 2 AS a) AS r ON l.a = r.a;
SELECT tuple(arrayMap(x -> x + l.a, [r.a])) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l RIGHT JOIN (SELECT 2 AS a) AS r ON l.a = r.a;
SELECT tuple(arrayMap(x -> x, [l.a])) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l INNER JOIN (SELECT 1 AS a) AS r ON l.a = r.a;
SELECT mapApply((k, v) -> (k, v + r.a), map(l.a, 1)) AS m, m.*, mapKeys(m), mapValues(m) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 1 AS a) AS r ON l.a = r.a;
SELECT tuple(l.a IN (SELECT 1)) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 1 AS a) AS r ON l.a = r.a;
SELECT tuple(l.a IN (SELECT 1 UNION ALL SELECT 2)) AS t, t.*, tupleElement(t, 1) FROM (SELECT 1 AS a) AS l LEFT JOIN (SELECT 1 AS a) AS r ON l.a = r.a;
SELECT tuple(l.a IN system.one) AS t, t.*, tupleElement(t, 1) FROM (SELECT 0 AS a) AS l LEFT JOIN (SELECT 0 AS a) AS r ON l.a = r.a;
