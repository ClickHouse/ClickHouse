-- A `read` node of a plan document for one node can name a table of another engine than `MergeTree`, and the document
-- of a query that reads such a table has a `read` node with the name of the table.

DROP TABLE IF EXISTS t_doc_memory;
DROP TABLE IF EXISTS t_doc_stripe;

CREATE TABLE t_doc_memory (m_id UInt64, m_name String) ENGINE = Memory;
CREATE TABLE t_doc_stripe (l_id UInt64, l_value UInt64) ENGINE = StripeLog;
INSERT INTO t_doc_memory SELECT number, 'n' || toString(number) FROM numbers(6);
INSERT INTO t_doc_stripe SELECT number, number * 10 FROM numbers(6);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a join of a `Memory` table and a `StripeLog` table, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "m", "op": "read", "table": "t_doc_memory", "columns": ["m_id", "m_name"], "filter": "m_id < 4"},
  {"id": "l", "op": "read", "table": "t_doc_stripe", "columns": ["l_id", "l_value"]},
  {"id": "j", "op": "join", "inputs": ["m", "l"], "on": "m_id = l_id"},
  {"id": "p", "op": "project", "input": "j", "columns": ["m_name", "l_value"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["m_name ASC"]}]}$plan$;
SELECT m_name, l_value FROM t_doc_memory JOIN t_doc_stripe ON m_id = l_id WHERE m_id < 4 ORDER BY m_name;

SELECT '-- the document of that query';
EXPLAIN plan_document = 1
SELECT m_name, l_value FROM t_doc_memory JOIN t_doc_stripe ON m_id = l_id WHERE m_id < 4 ORDER BY m_name
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a query without a table reads the table `system.one`';
EXPLAIN plan_document = 1 SELECT 1 + 1 AS two
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a document that reads the table `system.one`';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["dummy + 41 AS answer"]}]}$plan$;

SELECT '-- a table function has no name that a document can read';
EXPLAIN plan_document = 1 SELECT number FROM numbers(10); -- { serverError NOT_IMPLEMENTED }

SELECT '-- a temporary table is only in this session';
CREATE TEMPORARY TABLE t_doc_temporary (x UInt64);
EXPLAIN plan_document = 1 SELECT x FROM t_doc_temporary; -- { serverError NOT_IMPLEMENTED }
DROP TEMPORARY TABLE t_doc_temporary;

DROP TABLE t_doc_memory;
DROP TABLE t_doc_stripe;
