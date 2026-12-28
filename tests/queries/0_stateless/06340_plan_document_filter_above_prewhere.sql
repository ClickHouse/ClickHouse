-- The plan of a query can have a `Filter` step above a read whose `PREWHERE` has all conditions of `WHERE`. The step
-- only has the calls of `indexHint` that the server makes from a chain of comparisons, and it removes no row. The
-- document of such a query has the conditions one time, in the `read` node.

DROP TABLE IF EXISTS t_doc_chain;

CREATE TABLE t_doc_chain (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_doc_chain SELECT number, number + 1, number % 7 FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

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
