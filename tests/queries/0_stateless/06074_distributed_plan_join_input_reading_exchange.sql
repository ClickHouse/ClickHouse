-- Tags: no-fasttest
-- no-fasttest: a remote distributed plan needs the stateless worker configuration.
-- Random settings limits: query_plan_remove_unused_columns=(1, None)
-- query_plan_remove_unused_columns: at 0 the second query finishes even without the fix.

-- A task re-optimizes its fragment of a distributed plan. An optimization there must not drop a join input that reads an
-- exchange: the producers of the exchange would wait for it, and the query would not finish after returning its result.
-- https://github.com/ClickHouse/ClickHouse/issues/139480

SET enable_parallel_replicas = 0;
-- Distributed aggregation cannot enforce a global `max_rows_to_group_by`, so pin it to 0.
SET max_rows_to_group_by = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 0, distributed_plan_fallback_to_local_execution = 0;
-- Only a streaming exchange has producers that wait for their reader.
SET distributed_plan_force_exchange_kind = 'Streaming';
SET max_execution_time = 120;

CREATE TABLE u (id UInt32, age Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE c (post_id UInt32) ENGINE = MergeTree ORDER BY post_id;
CREATE TABLE p (likes Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t (x UInt32) ENGINE = MergeTree ORDER BY x;
INSERT INTO u VALUES (1, 10), (2, 20);
INSERT INTO c VALUES (1);
INSERT INTO p VALUES (5);
INSERT INTO t SELECT number FROM numbers(100);

-- The `WHERE` makes the join with `p` an always-false `INNER JOIN` above an exchange (`query_plan_short_circuit_constant_false_join`).
SELECT count() FROM u LEFT JOIN c ON u.id = c.post_id LEFT JOIN p ON FALSE WHERE p.likes >= u.age
SETTINGS query_plan_short_circuit_constant_false_join = 1, query_plan_convert_outer_join_to_inner_join = 1;

-- The second subquery reads the join of the first one, whose subquery side it does not use (`query_plan_remove_unused_joins`).
SELECT sum(a + b) FROM
(
    SELECT n, (SELECT count() FROM t WHERE x < n) AS a, (SELECT count() FROM t WHERE x > n) AS b
    FROM (SELECT number AS n FROM numbers(5))
)
SETTINGS query_plan_remove_unused_joins = 1;

DROP TABLE u;
DROP TABLE c;
DROP TABLE p;
DROP TABLE t;
