-- https://github.com/ClickHouse/ClickHouse/issues/147188
-- A filter that is only a column name puts this column into the header twice: as the filter and as a column of the query.
-- After the filter is applied, one of the two is erased, and the name must still refer to the other one.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_fallback_to_local_execution = 0;
SET distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_nullable;
DROP ROW POLICY IF EXISTS p ON t;

CREATE TABLE t (c0 UInt8, c1 UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (0, 5), (1, 6), (2, 7), (2, 8);
CREATE TABLE t_nullable (c0 Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_nullable VALUES (0), (1), (NULL), (3);

SET additional_table_filters = {'t': 'c0', 't_nullable': 'c0'};

SELECT '-- additional_table_filters: ORDER BY';
SELECT c0 FROM t ORDER BY c0;
SELECT '-- additional_table_filters: DISTINCT';
SELECT DISTINCT c0 FROM t ORDER BY c0;
SELECT '-- additional_table_filters: LIMIT BY';
SELECT c0 FROM t ORDER BY c0 LIMIT 1 BY c0;
SELECT '-- additional_table_filters: window function';
SELECT c0, count() OVER (PARTITION BY c0) FROM t ORDER BY c0;
SELECT '-- additional_table_filters: Nullable column';
SELECT c0 FROM t_nullable ORDER BY c0;

SET additional_table_filters = {};
CREATE ROW POLICY p ON t USING c0 TO ALL;

SELECT '-- row policy';
SELECT c0 FROM t ORDER BY c0;
SELECT '-- row policy, the sort reads the header without the removal of unused columns';
SELECT c0 FROM t ORDER BY c0 SETTINGS query_plan_remove_unused_columns = 0;
SELECT '-- row policy and additional_table_filters';
SELECT c0 FROM t ORDER BY c0 SETTINGS additional_table_filters = {'t': 'c0'};

DROP ROW POLICY p ON t;
DROP TABLE t;
DROP TABLE t_nullable;
