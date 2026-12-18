-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_distributed_plan;
CREATE TABLE t_substrait_distributed_plan (id Int64, name String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_substrait_distributed_plan VALUES (1, 'a'), (2, 'b');

SET make_distributed_plan = 1;
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT a.name FROM t_substrait_distributed_plan AS a JOIN t_substrait_distributed_plan AS b ON a.id = b.id);
SET distributed_plan_max_rows_to_broadcast = 0;
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT id FROM t_substrait_distributed_plan);
SET make_distributed_plan = 0;
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT id FROM t_substrait_distributed_plan SETTINGS make_distributed_plan = 1);

DROP TABLE t_substrait_distributed_plan;
