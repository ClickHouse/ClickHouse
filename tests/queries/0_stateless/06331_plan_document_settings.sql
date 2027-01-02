-- A server that runs a part of a distributed plan must not see whether the plan is from SQL or from a plan document.
-- The settings that keep a document as written are only for the planning on the server that gets the document, so a
-- task runs its part of the plan with the settings of the client.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server, each as a task.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;
-- The planning of a document sets it to 0.
SET optimize_trivial_count_query = 1;
-- With these settings a task makes a runtime filter for a join of its part of a plan.
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash';

-- The join and the read of its left input are in one stage. A step that makes a filter and has no filter exchange
-- does nothing in a task, for a plan from SQL and for a plan from a document. The task makes the filter of its join.
SET log_comment = '06331_task_of_plan_document';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SET log_comment = '';

SYSTEM FLUSH LOGS query_log;

SELECT '-- tasks ran; tasks that got a planning setting of the document; a task made a filter; the filter dropped rows';
SELECT
    count() > 0,
    countIf(Settings['optimize_trivial_count_query'] = '0'),
    sum(ProfileEvents['RuntimeFiltersCreated']) > 0,
    sum(ProfileEvents['RuntimeFilterRowsPassed']) < sum(ProfileEvents['RuntimeFilterRowsChecked'])
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND NOT is_initial_query AND log_comment = '06331_task_of_plan_document';

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;

-- ------------------------------------------------------------

-- A plan document states what its nodes do. Settings that change the meaning of the text of a query must not change that.

SET join_runtime_filter_min_probe_rows = DEFAULT, join_algorithm = DEFAULT;

DROP TABLE IF EXISTS left_rows;
DROP TABLE IF EXISTS right_rows;
CREATE TABLE left_rows (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
CREATE TABLE right_rows (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
INSERT INTO left_rows VALUES (1), (1), (2), (3);
INSERT INTO right_rows VALUES (1), (1), (2);

SELECT '-- The strictness of a join: `all`';
SELECT count() FROM left_rows INNER ALL JOIN right_rows ON x = y;
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "all", "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS join_default_strictness = 'ANY';
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS join_default_strictness = '';

SELECT '-- The strictness of a join: `any`';
SELECT count() FROM left_rows INNER ANY JOIN right_rows ON x = y SETTINGS any_join_distinct_right_table_keys = 0;
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS any_join_distinct_right_table_keys = 1;

SELECT '-- `additional_result_filter`: a node below the result changes the column';
SELECT x + 1 AS x FROM left_rows ORDER BY x SETTINGS additional_result_filter = 'x > 2';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["x + 1 AS x"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x"]}]}' SETTINGS additional_result_filter = 'x > 2';

SELECT '-- Only the result has the column';
SELECT sum(x) AS total FROM left_rows SETTINGS additional_result_filter = 'total > 6';
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(x) AS total"]}]}' SETTINGS additional_result_filter = 'total > 6';

SELECT '-- After the limit';
SELECT x FROM left_rows ORDER BY x LIMIT 3 SETTINGS additional_result_filter = 'x > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 3}]}' SETTINGS additional_result_filter = 'x > 1';

SELECT '-- Not in the plan of a set and not in the plan of a scalar';
SELECT x, (SELECT min(x) FROM left_rows) AS lowest FROM left_rows WHERE x IN (SELECT y AS x FROM right_rows) ORDER BY x
SETTINGS additional_result_filter = 'x > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "rows_of_set", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "__plan_set_x", "op": "project", "input": "rows_of_set", "columns": ["y AS x"]},
  {"id": "rows_of_scalar", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "__plan_scalar_lowest", "op": "aggregate", "input": "rows_of_scalar", "aggregates": ["min(x) AS x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x IN __plan_set_x", "sets": ["__plan_set_x"]},
  {"id": "p", "op": "project", "input": "f", "columns": ["x", "__plan_scalar_lowest AS lowest"], "scalars": ["__plan_scalar_lowest"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x"]}]}' SETTINGS additional_result_filter = 'x > 1';

SELECT '-- In a plan with exchanges';
SELECT x, count() AS c FROM left_rows INNER JOIN right_rows ON x = y GROUP BY x ORDER BY x SETTINGS additional_result_filter = 'c > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"], "mode": "parallel"},
  {"id": "xl", "op": "exchange", "kind": "shuffle", "input": "l", "keys": ["x"]},
  {"id": "xr", "op": "exchange", "kind": "shuffle", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xr"], "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["x"], "aggregates": ["count() AS c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "a"},
  {"id": "s", "op": "sort", "input": "g", "by": ["x"]}]}'
SETTINGS additional_result_filter = 'c > 1';

SELECT '-- `extremes` are the ones of the result: a sort with a limit';
SELECT x FROM left_rows ORDER BY x DESC LIMIT 2 SETTINGS extremes = 1;
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["x DESC"], "limit": 2}]}' SETTINGS extremes = 1;

SELECT '-- Without the rows that `limit_by` drops, with the ones that `additional_result_filter` drops';
SELECT x, y FROM (SELECT x, x * 10 + number AS y FROM left_rows, numbers(3) ORDER BY x, y LIMIT 1 BY x) ORDER BY x
SETTINGS extremes = 1, additional_result_filter = 'x < 3';
RUN PLAN '{"version": 1, "result": "l", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "n", "op": "project", "input": "r", "columns": ["x", "range(3) AS number"]},
  {"id": "a", "op": "array_join", "input": "n", "columns": ["number"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["x", "x * 10 + number AS y"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x", "y"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["x"], "limit": 1}]}' SETTINGS extremes = 1, additional_result_filter = 'x < 3';

SELECT '-- With a set and a scalar';
SELECT x, (SELECT min(x) FROM left_rows) AS lowest FROM left_rows WHERE x IN (SELECT y FROM right_rows) ORDER BY x SETTINGS extremes = 1;
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "__plan_set_y", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "rows_of_scalar", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "__plan_scalar_lowest", "op": "aggregate", "input": "rows_of_scalar", "aggregates": ["min(x) AS x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x IN __plan_set_y", "sets": ["__plan_set_y"]},
  {"id": "p", "op": "project", "input": "f", "columns": ["x", "__plan_scalar_lowest AS lowest"], "scalars": ["__plan_scalar_lowest"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x"]}]}' SETTINGS extremes = 1;

SELECT '-- In a plan with exchanges';
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["x"]}]}' SETTINGS extremes = 1;
RUN PLAN '{"version": 1, "result": "g", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "r"}]}'
SETTINGS extremes = 1, additional_result_filter = 'x < 3'; -- { serverError NOT_IMPLEMENTED }

DROP TABLE left_rows;
DROP TABLE right_rows;

-- ------------------------------------------------------------

-- A plan document runs with the settings of one query, so a query whose subquery has another value has no document.

SET least_greatest_legacy_null_behavior = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

DROP VIEW IF EXISTS view_with_settings;
DROP TABLE IF EXISTS numbers_or_null;
CREATE TABLE numbers_or_null (v Nullable(Int32)) ENGINE = Memory;
INSERT INTO numbers_or_null VALUES (NULL), (1);
CREATE VIEW view_with_settings AS SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1;

-- A subquery, one below another subquery, one without a table, a branch of a union, a `WITH` subquery, a set, a view
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM (SELECT v FROM numbers_or_null LIMIT 5) SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(materialize(NULL::Nullable(Int32)), 2) AS l SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM (SELECT v AS l FROM numbers_or_null UNION ALL (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1)); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 WITH lowest AS (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1) SELECT l FROM lowest; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT v FROM numbers_or_null WHERE v IN (SELECT least(v, 2) FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 1); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT l FROM view_with_settings; -- { serverError NOT_IMPLEMENTED }

SELECT '-- The same value as in the query';
EXPLAIN plan_document = 1 SELECT l FROM (SELECT least(v, 2) AS l FROM numbers_or_null SETTINGS least_greatest_legacy_null_behavior = 0);

SELECT '-- The value of the whole query: the document runs with the same value';
EXPLAIN plan_document = 1 SELECT least(v, 2) AS l FROM numbers_or_null ORDER BY l SETTINGS least_greatest_legacy_null_behavior = 1;
SELECT least(v, 2) AS l FROM numbers_or_null ORDER BY l SETTINGS least_greatest_legacy_null_behavior = 1;
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "numbers_or_null", "columns": ["v"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["least(v, 2) AS l"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["l"]}]}' SETTINGS least_greatest_legacy_null_behavior = 1;

DROP VIEW view_with_settings;
DROP TABLE numbers_or_null;

-- ------------------------------------------------------------

-- The export of a plan document plans the query without the optimizations that have no form in a document. A `SETTINGS`
-- clause that turns one of them on does not change this, and does not prevent the export.

SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_sales;
DROP TABLE IF EXISTS t_days;
CREATE TABLE t_sales (day UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day;
CREATE TABLE t_days (d UInt32) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_sales VALUES (1, 10);
INSERT INTO t_days VALUES (1);

SELECT '-- the clause of the query';
EXPLAIN plan_document = 1
SELECT day, amount FROM t_sales JOIN t_days ON day = d SETTINGS enable_join_runtime_filters = 1, query_plan_optimize_lazy_materialization = 1;

SELECT '-- the clause of a subquery';
EXPLAIN plan_document = 1
SELECT day, amount FROM (SELECT * FROM t_sales SETTINGS optimize_use_projections = 1) AS sales JOIN t_days ON day = d;

SELECT '-- another setting of a subquery';
EXPLAIN plan_document = 1
SELECT day, amount FROM (SELECT * FROM t_sales SETTINGS join_use_nulls = 1) AS sales JOIN t_days ON day = d
SETTINGS join_use_nulls = 0; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_sales;
DROP TABLE t_days;
