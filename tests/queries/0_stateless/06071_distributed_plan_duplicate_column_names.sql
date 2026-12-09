-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- The columns of a result that share a name keep their own values over the exchanges of a distributed plan.

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;
-- A plan that cannot be distributed fails here instead of running on the initiator.
SET distributed_plan_fallback_to_local_execution = 0;

SET distributed_plan_force_exchange_kind = 'Streaming';

SELECT * APPLY (x -> (x AS z)) FROM (SELECT number a, number + 10 b FROM numbers(2)) ORDER BY ALL;

SELECT * FROM (SELECT number AS b FROM numbers(2)) CROSS JOIN (SELECT number + 10 AS b FROM numbers(2)) ORDER BY ALL
SETTINGS joined_subquery_requires_alias = 0;

SELECT 1, * FROM (SELECT 2 x) a LEFT JOIN (SELECT 1, 3 y) b ON y = x;

SELECT x, l.x, r.x FROM (SELECT toUInt8(number + 1) x FROM numbers(2)) l
FULL JOIN (SELECT toUInt16(number + 2) x FROM numbers(2)) r USING (x) ORDER BY ALL;

SET distributed_plan_force_exchange_kind = 'Persisted';

SELECT * APPLY (x -> (x AS z)) FROM (SELECT number a, number + 10 b FROM numbers(2)) ORDER BY ALL;

SELECT * FROM (SELECT number AS b FROM numbers(2)) CROSS JOIN (SELECT number + 10 AS b FROM numbers(2)) ORDER BY ALL
SETTINGS joined_subquery_requires_alias = 0;

SELECT 1, * FROM (SELECT 2 x) a LEFT JOIN (SELECT 1, 3 y) b ON y = x;

SELECT x, l.x, r.x FROM (SELECT toUInt8(number + 1) x FROM numbers(2)) l
FULL JOIN (SELECT toUInt16(number + 2) x FROM numbers(2)) r USING (x) ORDER BY ALL;
