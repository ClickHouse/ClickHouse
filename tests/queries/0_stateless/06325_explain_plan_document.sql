-- `EXPLAIN plan_document = 1` writes the plan of a query as a plan document: the JSON text that `RUN PLAN` takes.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total Float64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 100, number FROM numbers(20000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

EXPLAIN plan_document = 1 SELECT c_id FROM t_doc_customers; -- { serverError SUPPORT_IS_DISABLED }

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the plan of a query for one node';
EXPLAIN plan_document = 1
SELECT c_region, sum(o_total) AS total
FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region ORDER BY total DESC LIMIT 3
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the document gives the rows of the query';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "top", "op": "sort", "input": "a", "by": ["total DESC"], "limit": 3}]}$plan$;

SELECT '-- steps and options that have no form in a document';
EXPLAIN plan_document = 1 SELECT c_region, count() FROM t_doc_customers GROUP BY c_region WITH TOTALS; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1, json = 1 SELECT c_id FROM t_doc_customers; -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- a sort with a limit in two phases: each node returns its first rows, one node merges them';
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "phase": "final", "input": "g"}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "phase": "final", "input": "g"}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "sh"},
  {"id": "ps", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "phase": "final", "input": "g"}]}$plan$;

SELECT '-- sort phases that are not correct';
-- A partial sort without a final sort.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A final sort without a partial sort.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "fs", "op": "sort", "phase": "final", "input": "g"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A sort in two phases must have a limit.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "phase": "final", "input": "g"}]}$plan$; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;

-- ------------------------------------------------------------

-- An expression of a plan document can have a lambda. `EXPLAIN plan_document = 1` writes a lambda of a plan as
-- `argument -> body`, with the columns of the node's input in the body under their names.

DROP TABLE IF EXISTS t_doc_arrays;

CREATE TABLE t_doc_arrays (a_id UInt64, a_values Array(UInt64), x UInt64) ENGINE = MergeTree ORDER BY a_id;
INSERT INTO t_doc_arrays VALUES (1, [1, 2, 3], 10), (2, [4, 5], 20), (3, [], 30);

SELECT '-- a lambda in a project node and in a filter, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_arrays", "columns": ["a_id", "a_values", "x"], "filter": "arrayExists(v -> v > 1, a_values)"},
  {"id": "p", "op": "project", "input": "r", "columns": ["a_id", "arrayMap(v -> v + x, a_values) AS shifted"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a_id ASC"]}]}$plan$;
SELECT a_id, arrayMap(v -> v + x, a_values) FROM t_doc_arrays WHERE arrayExists(v -> v > 1, a_values) ORDER BY a_id;

SELECT '-- the document of a query: a lambda without a column of the table, with one, and a lambda in a lambda';
EXPLAIN plan_document = 1
SELECT
    arrayMap(v -> toString(v), a_values) AS texts,
    arrayMap(v -> v + x, a_values) AS shifted,
    arrayMap(v -> arraySum(arrayMap(w -> w * v + x, a_values)), a_values) AS sums
FROM t_doc_arrays
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1
FORMAT TSVRaw;

SELECT '-- the body uses the argument `x` and the column `x` of the table: the argument gets another name in the document';
EXPLAIN plan_document = 1
SELECT arrayMap(x -> x + t_doc_arrays.x, a_values) AS shifted FROM t_doc_arrays
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1
FORMAT TSVRaw;
SELECT a_id, arrayMap(x -> x + t_doc_arrays.x, a_values) AS shifted FROM t_doc_arrays ORDER BY a_id;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_arrays", "columns": ["a_id", "a_values", "x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["a_id", "arrayMap(x_2 -> x_2 + x, a_values) AS shifted"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a_id ASC"]}]}$plan$;

DROP TABLE t_doc_arrays;

-- ------------------------------------------------------------

-- The plan of a query can have a `Filter` step above a read whose `PREWHERE` has all conditions of `WHERE`. The step
-- only has the calls of `indexHint` that the server makes from a chain of comparisons, and it removes no row. The
-- document of such a query has the conditions one time, in the `read` node.

DROP TABLE IF EXISTS t_doc_chain;

CREATE TABLE t_doc_chain (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_doc_chain SELECT number, number + 1, number % 7 FROM numbers(100);

SELECT '-- all conditions are in PREWHERE: the document has no filter node';
EXPLAIN plan_document = 1 SELECT c FROM t_doc_chain WHERE a < b AND b < 10
SETTINGS optimize_move_to_prewhere = 1, optimize_and_compare_chain = 1, allow_reorder_prewhere_conditions = 0,
    query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the rows of such a document, then of the query';
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_chain", "columns": ["c", "a", "b"], "filter": "(a < b) AND (b < 10)"},
  {"id": "p", "op": "project", "input": "r", "columns": ["c"]},
  {"id": "t", "op": "aggregate", "input": "p", "aggregates": ["sum(c) AS total", "count() AS rows_of_result"]}]}$plan$;
SELECT sum(c), count() FROM t_doc_chain WHERE a < b AND b < 10;

SELECT '-- one condition stays in WHERE: the document has it in the read node, after the one of PREWHERE';
EXPLAIN plan_document = 1 SELECT c FROM t_doc_chain WHERE a < b AND b < 10
SETTINGS optimize_move_to_prewhere = 1, optimize_and_compare_chain = 1, allow_reorder_prewhere_conditions = 0,
    move_all_conditions_to_prewhere = 0, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the chain is below an OR: the document has no call of indexHint';
EXPLAIN plan_document = 1 SELECT c FROM t_doc_chain WHERE (a < b AND b < 10) OR a = 50
SETTINGS optimize_move_to_prewhere = 1, optimize_and_compare_chain = 1, allow_reorder_prewhere_conditions = 0,
    query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

DROP TABLE t_doc_chain;

-- ------------------------------------------------------------

-- The document of a plan gives the rows of that plan. Two shapes of a filter need care in the export:
-- a filter that also returns a column whose values depend on the rows it is computed on, and a filter on one use
-- of a node that has more than one use.

DROP TABLE IF EXISTS t_doc_export_rows;
CREATE TABLE t_doc_export_rows (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_doc_export_rows SELECT number FROM numbers(10);

SELECT '-- the plan computes `r` one time, for the condition and for the result, and so does the document';
EXPLAIN plan_document = 1
SELECT n, rowNumberInBlock() AS r FROM t_doc_export_rows WHERE r % 2 = 0 ORDER BY n
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the condition does not use `r`: the document would number only the rows that pass, so there is none';
EXPLAIN plan_document = 1
SELECT n, r FROM (SELECT n, rowNumberInBlock() AS r FROM t_doc_export_rows) WHERE n % 2 = 0; -- { serverError NOT_IMPLEMENTED }

SELECT '-- such a function only in the condition has a document';
EXPLAIN plan_document = 1
SELECT n FROM t_doc_export_rows WHERE rowNumberInBlock() % 2 = 0
SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the node `r` has two uses and only one of them has a filter';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "n < 5"},
  {"id": "l", "op": "project", "input": "f", "columns": ["n AS ln"]},
  {"id": "rr", "op": "project", "input": "r", "columns": ["n AS rn"]},
  {"id": "j", "op": "join", "inputs": ["l", "rr"], "kind": "inner", "on": "ln % 1 = rn % 1"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the document of that plan keeps the filter out of the node with two uses';
-- The planner gives the join a constant column for `count` only with this setting, and the document shows it.
SET query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "n < 5"},
  {"id": "l", "op": "project", "input": "f", "columns": ["n AS ln"]},
  {"id": "rr", "op": "project", "input": "r", "columns": ["n AS rn"]},
  {"id": "j", "op": "join", "inputs": ["l", "rr"], "kind": "inner", "on": "ln % 1 = rn % 1"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- that document gives the rows of the plan';
RUN PLAN $plan${"version": 1, "result": "project_7", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "filter_2", "op": "filter", "input": "read_1", "condition": "n < 5"},
  {"id": "project_3", "op": "project", "input": "filter_2", "columns": ["n AS ln"]},
  {"id": "project_4", "op": "project", "input": "read_1", "columns": ["n AS rn"]},
  {"id": "join_5", "op": "join", "inputs": ["project_3", "project_4"], "algorithm": "hash", "on": "(ln % 1) = (rn % 1)", "columns": ["ln"]},
  {"id": "aggregate_6", "op": "aggregate", "input": "join_5", "aggregates": ["count() AS count_1"]},
  {"id": "project_7", "op": "project", "input": "aggregate_6", "columns": ["count_1 AS c"]}]}$plan$;

DROP TABLE t_doc_export_rows;

-- ------------------------------------------------------------

-- A document has the condition of the query, not the internal column of the text index that can replace it.

SET query_plan_merge_expressions = 1, optimize_aggregation_in_order = 0;
SET use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;

DROP TABLE IF EXISTS text_index_export;
CREATE TABLE text_index_export (id UInt64, s String, INDEX i s TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO text_index_export SELECT number, concat('word', number % 7, ' other', number % 5) FROM numbers(1000);

SELECT sum(id) FROM text_index_export WHERE hasToken(s, 'word3');
EXPLAIN plan_document = 1 SELECT sum(id) FROM text_index_export WHERE hasToken(s, 'word3');
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "text_index_export", "columns": ["id", "s"], "filter": "hasToken(s, 'word3')"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(id) AS total"]}]}$plan$;

DROP TABLE text_index_export;
