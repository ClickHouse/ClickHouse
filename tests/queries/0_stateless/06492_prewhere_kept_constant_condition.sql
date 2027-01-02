-- A condition like `if(x, 1, 1)` has a constant result, but it is moved to PREWHERE, and the read returns it as a full column.

DROP TABLE IF EXISTS t_kept_condition;
DROP TABLE IF EXISTS t_kept_condition_memory;

-- Only one row has array elements, so the result of an ARRAY JOIN without an ORDER BY has one possible order.
CREATE TABLE t_kept_condition (id UInt32, v UInt32, a Array(UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_kept_condition VALUES (1, 5, [10, 11]), (2, 7, []);
CREATE TABLE t_kept_condition_memory (id UInt32, v UInt32, a Array(UInt32)) ENGINE = Memory;
INSERT INTO t_kept_condition_memory VALUES (1, 5, [10, 11]), (2, 7, []);

SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

-- { echoOn }

SELECT count() > 0 FROM (EXPLAIN actions = 1, pretty = 0 SELECT id, if(v > 5, 1, 1) AS f FROM t_kept_condition WHERE f ORDER BY id) WHERE explain ILIKE '%Prewhere filter column: if(%' SETTINGS enable_parallel_replicas = 0;

SELECT id, if(v > 5, 1, 1) AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT id, if(v > 5, 3, 3) AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT id, coalesce(1, v) AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT id, if(NULL, v, 1) AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT id, ignore(v) = 0 AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT DISTINCT id, if(v > 5, 1, 1) AS f FROM t_kept_condition WHERE f ORDER BY id;
SELECT a, if(v > 5, 1, 1) AS f FROM t_kept_condition ARRAY JOIN a WHERE f ORDER BY a;
SELECT id, if(v > 5, 1, 1) AS f FROM merge(currentDatabase(), '^t_kept_condition$') WHERE f ORDER BY id;
SELECT id, if(v > 5, 1, 1) AS f FROM t_kept_condition_memory WHERE f ORDER BY id;

-- Only `f` is moved, the rest of the filter stays.
SELECT id, if(v > 5, 1, 1) AS f FROM t_kept_condition WHERE f AND id + v + length(a) > 0 ORDER BY id;
SELECT id, if(v > 5, 1, 1) AS f, f AND id + v + length(a) > 0 AS h FROM t_kept_condition WHERE h ORDER BY id;
SELECT id, if(v > 5, 0, 0) AS f, f AND id + v + length(a) > 0 AS h FROM t_kept_condition WHERE h ORDER BY id;

-- No ORDER BY here: with it the distributed plan did not fail.
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0;
SELECT a FROM t_kept_condition ARRAY JOIN a WHERE ignore(id) = 0 SETTINGS query_plan_remove_unused_columns = 0;
SELECT a, if(v > 5, 1, 1) AS f FROM t_kept_condition ARRAY JOIN a WHERE f SETTINGS query_plan_remove_unused_columns = 1;

-- { echoOff }

DROP TABLE t_kept_condition;
DROP TABLE t_kept_condition_memory;
