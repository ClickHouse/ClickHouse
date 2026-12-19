-- `FlattenRedundantSubqueriesPass` keeps the subqueries with `enable_parallel_replicas`, which the test runner randomizes.
SET enable_parallel_replicas = 0;
SET explain_query_plan_default = 'legacy';
DROP TABLE IF EXISTS test_table;
CREATE TABLE test_table
(
    id UInt64,
    value String
) ENGINE=MergeTree ORDER BY id;

DROP VIEW IF EXISTS test_view;
CREATE VIEW test_view AS SELECT id, value FROM test_table;

EXPLAIN header = 1 SELECT sum(id) FROM test_view;

DROP VIEW test_view;
DROP TABLE test_table;
