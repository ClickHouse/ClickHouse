SET explain_query_plan_default = 'legacy';
CREATE TABLE t0 (c0 Int, c1 Int) ENGINE = Memory;

INSERT INTO t0 VALUES (1, 2);
INSERT INTO t0 VALUES (2, 3);

SET enable_parallel_replicas=0;
SET enable_join_runtime_filters=1;
SET join_runtime_filter_min_probe_rows=0;
SET join_runtime_filter_on_composite_key = 0; -- Pinned because the filter on the tuple of the keys adds steps and a column named by a hash to the asserted plan
SET query_plan_optimize_join_order_randomize = 0; -- Pinned because the test asserts on join plan/order
SET optimize_move_to_prewhere = 0; -- Pinned because `Memory` tables support PREWHERE and the move would change the asserted plan

SELECT explain
FROM (
   EXPLAIN header=1, keep_logical_steps=1
   SELECT 1 FROM t0 JOIN (SELECT 1 a) tx ON t0.c0 = tx.a
);

SELECT 1 FROM t0 JOIN (SELECT 1 a) tx ON t0.c0 = tx.a;


SELECT explain
FROM (
   EXPLAIN header=1, keep_logical_steps=1
   SELECT 1 FROM t0 JOIN (SELECT 1 AS a, 2 AS b) tx ON t0.c0 = tx.a AND t0.c1 = tx.b
);

SELECT 1 FROM t0 JOIN (SELECT 1 AS a, 2 AS b) tx ON t0.c0 = tx.a AND t0.c1 = tx.b;
