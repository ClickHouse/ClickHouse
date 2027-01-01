-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.
-- Random settings limits: max_threads=(4, None)
-- max_threads: with one thread, `UNION ALL` over a streaming exchange can hang, https://github.com/ClickHouse/ClickHouse/issues/138965

-- Result columns with one name and different types keep their own values over the exchanges of a distributed plan.

DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 2;
INSERT INTO t SELECT number FROM numbers(6);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;
-- A plan that cannot be distributed fails here instead of running on the initiator.
SET distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_force_shuffle_aggregation = 1, distributed_plan_max_rows_to_broadcast = 0;

SET distributed_plan_force_exchange_kind = 'Streaming';

SELECT 'Streaming';
SELECT a AS x, toString(count()) AS x FROM t GROUP BY a ORDER BY ALL;
SELECT * FROM (SELECT a AS x, toString(a + 10) AS x FROM t UNION ALL SELECT a, toString(count()) FROM t GROUP BY a) ORDER BY ALL;
SELECT * FROM (SELECT a AS x, toString(a) AS x FROM t EXCEPT ALL SELECT a + 3, toString(a + 3) FROM t) ORDER BY ALL;
SELECT l.* FROM (SELECT a AS x, a + 10 AS x, count() AS k FROM t GROUP BY a) AS l INNER JOIN t AS r ON l.k = r.a ORDER BY ALL;
SELECT l.a AS x, toString(r.a + 10) AS x FROM t AS l INNER JOIN t AS r ON l.a = r.a ORDER BY ALL;
-- The exchanges that these queries use. The outer query, which reads the plan, cannot be distributed itself.
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT a AS x, toString(count()) AS x FROM t GROUP BY a ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT * FROM (SELECT a AS x, toString(a + 10) AS x FROM t UNION ALL SELECT a, toString(count()) FROM t GROUP BY a) ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT l.a AS x, toString(r.a + 10) AS x FROM t AS l INNER JOIN t AS r ON l.a = r.a ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;

SET distributed_plan_force_exchange_kind = 'Persisted';

SELECT 'Persisted';
SELECT a AS x, toString(count()) AS x FROM t GROUP BY a ORDER BY ALL;
SELECT * FROM (SELECT a AS x, toString(a + 10) AS x FROM t UNION ALL SELECT a, toString(count()) FROM t GROUP BY a) ORDER BY ALL;
SELECT * FROM (SELECT a AS x, toString(a) AS x FROM t EXCEPT ALL SELECT a + 3, toString(a + 3) FROM t) ORDER BY ALL;
SELECT l.* FROM (SELECT a AS x, a + 10 AS x, count() AS k FROM t GROUP BY a) AS l INNER JOIN t AS r ON l.k = r.a ORDER BY ALL;
SELECT l.a AS x, toString(r.a + 10) AS x FROM t AS l INNER JOIN t AS r ON l.a = r.a ORDER BY ALL;
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT a AS x, toString(count()) AS x FROM t GROUP BY a ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT * FROM (SELECT a AS x, toString(a + 10) AS x FROM t UNION ALL SELECT a, toString(count()) FROM t GROUP BY a) ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT arrayDistinct(JSONExtract(explain, 1, 'exchanges', 'Array(Tuple(mode String))').mode) FROM (EXPLAIN fragments = 1, json = 1 SELECT l.a AS x, toString(r.a + 10) AS x FROM t AS l INNER JOIN t AS r ON l.a = r.a ORDER BY ALL) SETTINGS distributed_plan_fallback_to_local_execution = 1;

DROP TABLE t;
