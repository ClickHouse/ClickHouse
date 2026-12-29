-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds

-- A Vortex read runs the row policy, then `additional_table_filters`, then PREWHERE, each on the rows the previous one kept,
-- also when a part of them is applied inside the scan. `t_06523_no_push_down` applies nothing inside the scan: a table with the
-- `File` engine takes the format settings of its CREATE query.

DROP TABLE IF EXISTS t_06523;
DROP TABLE IF EXISTS t_06523_no_push_down;
CREATE TABLE t_06523 (id UInt32, tenant_value String) ENGINE = File(Vortex) SETTINGS input_format_vortex_filter_push_down = 1;
CREATE TABLE t_06523_no_push_down (id UInt32, tenant_value String) ENGINE = File(Vortex) SETTINGS input_format_vortex_filter_push_down = 0;
INSERT INTO t_06523 VALUES (0, '0'), (1, '1'), (2, '2'), (424242, 'HIDDEN');
INSERT INTO t_06523_no_push_down VALUES (0, '0'), (1, '1'), (2, '2'), (424242, 'HIDDEN');

SET additional_table_filters = {'t_06523': 'id < 424242', 't_06523_no_push_down': 'id < 424242'};

SELECT 'additional_table_filters, then PREWHERE';
SELECT count() FROM t_06523 PREWHERE throwIf(id = 424242) = 0 SETTINGS log_comment = '06523_push_down';
SELECT count() FROM t_06523_no_push_down PREWHERE throwIf(id = 424242) = 0 SETTINGS log_comment = '06523_no_push_down';

SET additional_table_filters = {'t_06523': 'lower(tenant_value) != \'hidden\'', 't_06523_no_push_down': 'lower(tenant_value) != \'hidden\''};
SELECT count() FROM t_06523 PREWHERE toUInt64(tenant_value) >= 1;
SELECT count() FROM t_06523_no_push_down PREWHERE toUInt64(tenant_value) >= 1;

SELECT 'conditions applied by the scan';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, max(ProfileEvents['VortexPrewhereConjunctsPushed']) > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('06523_push_down', '06523_no_push_down') AND type = 'QueryFinish'
GROUP BY log_comment ORDER BY log_comment;

DROP ROW POLICY IF EXISTS p_06523 ON t_06523, t_06523_no_push_down;
CREATE ROW POLICY p_06523 ON t_06523, t_06523_no_push_down USING lower(tenant_value) != 'hidden' TO ALL;

-- Without short circuit a single step for both would evaluate the filter on the row that the policy hides.
SELECT 'row policy, then additional_table_filters';
SET additional_table_filters = {'t_06523': 'toUInt64(tenant_value) >= 1', 't_06523_no_push_down': 'toUInt64(tenant_value) >= 1'};
SELECT count() FROM t_06523 SETTINGS short_circuit_function_evaluation = 'disable';
SELECT count() FROM t_06523_no_push_down SETTINGS short_circuit_function_evaluation = 'disable';

SELECT 'all three';
SET additional_table_filters = {'t_06523': 'id != 1', 't_06523_no_push_down': 'id != 1'};
SELECT id, tenant_value FROM t_06523 PREWHERE throwIf(id = 1) = 0 ORDER BY id;
SELECT id, tenant_value FROM t_06523_no_push_down PREWHERE throwIf(id = 1) = 0 ORDER BY id;
SET additional_table_filters = {'t_06523': 'id != 1 AND upper(tenant_value) != \'X\'', 't_06523_no_push_down': 'id != 1 AND upper(tenant_value) != \'X\''};
SELECT sum(id) FROM t_06523 PREWHERE id > 0;
SELECT sum(id) FROM t_06523_no_push_down PREWHERE id > 0;

DROP ROW POLICY p_06523 ON t_06523, t_06523_no_push_down;
DROP TABLE t_06523;
DROP TABLE t_06523_no_push_down;
