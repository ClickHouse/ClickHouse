-- A plan document is a query plan that a client writes as JSON. `RUN PLAN` checks the document and runs it as it
-- is written: the server does not change the order or the place of the operators and of the exchanges.

DROP TABLE IF EXISTS t_plan_orders;
DROP TABLE IF EXISTS t_plan_customers;

CREATE TABLE t_plan_orders (o_id UInt64, o_cust UInt64, o_total Float64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_plan_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_plan_orders;
SYSTEM STOP MERGES t_plan_customers;
INSERT INTO t_plan_orders SELECT number, number % 100, number FROM numbers(20000);
INSERT INTO t_plan_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"]}]}'; -- { serverError SUPPORT_IS_DISABLED }

SET allow_experimental_query_plan_document = 1;

SELECT '-- a plan for one node';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "inner", "on": "o_cust = c_id"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"]},
  {"id": "f", "op": "filter", "input": "a", "condition": "c_region != 'r0'"},
  {"id": "p", "op": "project", "input": "f", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["thousands DESC"]},
  {"id": "top", "op": "limit", "input": "s", "limit": 3}]}$plan$;

SELECT '-- the same in SQL';
SELECT c_region, sum(o_total) / 1000 AS thousands, count() AS orders_count
FROM t_plan_orders JOIN t_plan_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region HAVING c_region != 'r0' ORDER BY thousands DESC LIMIT 3;

SELECT '-- documents that are not correct';
RUN PLAN 'SELECT 1'; -- { serverError BAD_ARGUMENTS }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "hint": 1}]}'; -- { serverError BAD_ARGUMENTS }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["nope"]}]}'; -- { serverError UNKNOWN_IDENTIFIER }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "filter": "c_id IN (SELECT o_cust FROM t_plan_orders)"}]}'; -- { serverError NOT_IMPLEMENTED }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers UNION ALL SELECT 1", "columns": ["c_id"]}]}'; -- { serverError SYNTAX_ERROR }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "mode": "parallel"}]}'; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- shuffle join, aggregation in two phases';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "top", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "top", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3}]}$plan$
SETTINGS enable_join_runtime_filters = 0;

SELECT '-- broadcast join, partial aggregation, shuffle of the states, a projection after the gather';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "sh"},
  {"id": "g", "op": "exchange", "input": "fa", "kind": "gather"},
  {"id": "p", "op": "project", "input": "g", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "top", "op": "sort", "input": "p", "by": ["thousands DESC"], "limit": 3}]}$plan$;

-- The gather stays below the steps of the `project` node: the projection runs after the gather, as in the document.
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "sh"},
  {"id": "g", "op": "exchange", "input": "fa", "kind": "gather"},
  {"id": "p", "op": "project", "input": "g", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "top", "op": "sort", "input": "p", "by": ["thousands DESC"], "limit": 3}]}$plan$
SETTINGS enable_join_runtime_filters = 0;

SELECT '-- the same in SQL on one node';
SELECT c_region, sum(o_total) AS total, count() AS orders_count
FROM t_plan_orders JOIN t_plan_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region ORDER BY total DESC LIMIT 3;

DROP TABLE t_plan_orders;
DROP TABLE t_plan_customers;

-- ------------------------------------------------------------

-- Three forms of a plan document: a join of the kind `cross`, a node that returns no columns, and a result with one
-- column name two times.

DROP TABLE IF EXISTS t_doc_sizes;
DROP TABLE IF EXISTS t_doc_colors;

CREATE TABLE t_doc_sizes (s_id UInt64, s_name String) ENGINE = MergeTree ORDER BY s_id;
CREATE TABLE t_doc_colors (c_id UInt64, c_name String) ENGINE = MergeTree ORDER BY c_id;
INSERT INTO t_doc_sizes VALUES (1, 'small'), (2, 'large');
INSERT INTO t_doc_colors VALUES (1, 'red'), (2, 'green'), (3, 'blue');

SELECT '-- a cross join has no condition';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "t_doc_sizes", "columns": ["s_name"]},
  {"id": "b", "op": "read", "table": "t_doc_colors", "columns": ["c_name"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "kind": "cross"},
  {"id": "s", "op": "sort", "input": "j", "by": ["s_name ASC", "c_name ASC"]}]}$plan$;

SELECT '-- the document of a query with a cross join';
EXPLAIN plan_document = 1 SELECT s_name, c_name FROM t_doc_sizes, t_doc_colors
SETTINGS query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1, enable_join_runtime_filters = 0;

SELECT '-- a cross join with a condition is not correct';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_doc_sizes", "columns": ["s_id"]},
  {"id": "b", "op": "read", "table": "t_doc_colors", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "kind": "cross", "on": "s_id = c_id"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a read node without columns gives only the number of the rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_colors", "columns": [], "filter": "c_id > 1"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS colors"]}]}$plan$;

SELECT '-- the document of a query that reads no column';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_colors
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- one aggregate two times in the result: the document computes it one time';
EXPLAIN plan_document = 1 SELECT min(c_id), min(c_id), max(c_id) AS largest FROM t_doc_colors
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SELECT min(c_id), min(c_id), max(c_id) AS largest FROM t_doc_colors;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_colors", "columns": ["c_id"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["min(c_id) AS smallest", "max(c_id) AS largest"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["smallest AS `min(c_id)`", "smallest AS `min(c_id)`", "largest"]}]}$plan$
FORMAT TSVWithNames;

DROP TABLE t_doc_sizes;
DROP TABLE t_doc_colors;

-- ------------------------------------------------------------

-- A limit and an offset of a plan document can be any `UInt64` number, as in a query in SQL.

DROP TABLE IF EXISTS t_large_limit;
CREATE TABLE t_large_limit (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_large_limit SELECT number, 9 - number FROM numbers(6);

SELECT '-- the document of a query with a large limit, and its rows';
EXPLAIN plan_document = 1 SELECT dummy FROM system.one LIMIT 18446744073709551615;
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "l", "op": "limit", "input": "r", "limit": 18446744073709551615}]}$plan$;

SELECT '-- sort: the sum of the limit and the offset is larger than the largest number';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["b ASC"], "limit": 18446744073709551615, "offset": 3}]}$plan$;
SELECT '-- the rows of the query';
SELECT b FROM t_large_limit ORDER BY b LIMIT 18446744073709551615 OFFSET 3;

SELECT '-- limit with ties above a sort';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["b ASC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 18446744073709551615, "offset": 4, "with_ties": ["b ASC"]}]}$plan$;

SELECT '-- an offset without a limit: no rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 18446744073709551615}]}$plan$;

SELECT '-- limit_by, then the query';
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["b"], "limit": 18446744073709551615},
  {"id": "c", "op": "aggregate", "input": "l", "aggregates": ["count() AS n"]}]}$plan$;
SELECT count() FROM (SELECT b FROM t_large_limit LIMIT 18446744073709551615 BY b);

SELECT '-- a negative limit is refused';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "l", "op": "limit", "input": "r", "limit": -1}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_large_limit;

-- ------------------------------------------------------------

-- The expressions of a plan document follow `sql_compatible_division_for_integers` and the limits for the size of a query
-- as the text of a query does.

DROP TABLE IF EXISTS big;
CREATE TABLE big (x UInt64, y UInt64 ALIAS x / 1) ENGINE = MergeTree ORDER BY x;
-- As `Float64` the two numbers are equal.
INSERT INTO big VALUES (9007199254740992), (9007199254740993);
CREATE VIEW big_view AS SELECT x / 1 AS q FROM big;

SET sql_compatible_division_for_integers = 1;

SELECT 'SQL';
SELECT x / 1 AS q, toTypeName(x / 1) AS t FROM big ORDER BY q;

SELECT 'A projection, a filter, a set and a scalar';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"]},
    {"id": "p", "op": "project", "input": "r", "columns": ["x / 1 AS q", "toTypeName(divide(x, 1)) AS t"]},
    {"id": "s", "op": "sort", "input": "p", "by": ["q"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x / 1 = 9007199254740993"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "b", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 9007199254740992"},
    {"id": "__plan_set_b", "op": "project", "input": "b", "columns": ["x / 1 AS q"]},
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x IN (__plan_set_b)", "sets": ["__plan_set_b"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "b", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 9007199254740992"},
    {"id": "__plan_scalar_b", "op": "project", "input": "b", "columns": ["x / 1 AS q"]},
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x = __plan_scalar_b", "scalars": ["__plan_scalar_b"]}]}$plan$;

SELECT 'A view and an `ALIAS` column keep the division that they were created with';
SELECT DISTINCT toTypeName(q) FROM big_view;
EXPLAIN plan_document = 1 SELECT q FROM big_view; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT y FROM big; -- { serverError NOT_IMPLEMENTED }

SET sql_compatible_division_for_integers = 0;
EXPLAIN plan_document = 1 SELECT q FROM big_view;

SELECT 'The limits for the size of a query';
SET max_ast_elements = 60;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x > 1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1"}]}$plan$; -- { serverError TOO_BIG_AST }
SET max_ast_elements = 50000, max_ast_depth = 12;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
    {"id": "r", "op": "read", "table": "big", "columns": ["x"], "filter": "x > negate(negate(negate(negate(negate(negate(negate(negate(1))))))))"}]}$plan$; -- { serverError TOO_DEEP_AST }
SET max_ast_depth = 1000;

DROP VIEW big_view;
DROP TABLE big;
