-- `uniq` over rows that are distinct by its arguments is replaced with `count` in the query plan.

SET optimize_uniq_to_count = 1;
SET explain_query_plan_default = 'legacy';

-- The rows of a view are distinct too.
CREATE VIEW v_uniq_to_count_in_plan AS SELECT number % 3 AS a FROM numbers(6) GROUP BY a;
SELECT uniq(a) FROM v_uniq_to_count_in_plan;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(a) FROM v_uniq_to_count_in_plan);

-- Every `uniq` of a query is replaced on its own, next to other aggregate functions.
SELECT uniq(a), uniqExact(a), sum(a) FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a);
SELECT countIf(explain LIKE '%Function: count()%'), countIf(explain LIKE '%Function: sum(%')
FROM (EXPLAIN actions = 1 SELECT uniq(a), uniqExact(a), sum(a) FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a));

-- A UNION ALL can repeat a row, so `uniq` stays.
SELECT uniq(a) FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a UNION ALL SELECT number % 3 AS a FROM numbers(6) GROUP BY a);
SELECT countIf(explain LIKE '%Function: uniq(%')
FROM (EXPLAIN actions = 1 SELECT uniq(a) FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a UNION ALL SELECT number % 3 AS a FROM numbers(6) GROUP BY a));

-- An arrayJoin can repeat a row, so `uniq` stays.
SELECT uniq(b) FROM (SELECT arrayJoin([a, a]) AS b FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a));
SELECT countIf(explain LIKE '%Function: uniq(%')
FROM (EXPLAIN actions = 1 SELECT uniq(b) FROM (SELECT arrayJoin([a, a]) AS b FROM (SELECT number % 3 AS a FROM numbers(6) GROUP BY a)));

DROP VIEW v_uniq_to_count_in_plan;
