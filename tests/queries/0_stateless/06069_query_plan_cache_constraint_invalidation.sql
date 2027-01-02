-- A predicate removed by `optimize_using_constraints` must not survive the constraint in a cached plan.
SET enable_query_plan_cache = 1;
SET enable_parallel_replicas = 0;
SET convert_query_to_cnf = 1;
SET optimize_using_constraints = 1;

DROP TABLE IF EXISTS qpc_constraint;
CREATE TABLE qpc_constraint (a UInt64, CONSTRAINT c CHECK a > 0) ENGINE = MergeTree ORDER BY a;
INSERT INTO qpc_constraint VALUES (1);

SELECT a FROM qpc_constraint WHERE a > 0 ORDER BY a;
ALTER TABLE qpc_constraint DROP CONSTRAINT c;
INSERT INTO qpc_constraint VALUES (0);
SELECT a FROM qpc_constraint WHERE a > 0 ORDER BY a;
SELECT a FROM qpc_constraint WHERE a > 0 ORDER BY a SETTINGS enable_query_plan_cache = 0;

DROP TABLE qpc_constraint;
