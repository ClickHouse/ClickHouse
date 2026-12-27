-- Without rows, an aggregation with only constant keys returns no row, and an aggregation without keys returns one row.
-- The plan has no keys in both cases, so the first one has no document: its document would return one row too.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 1, empty_result_for_aggregation_by_empty_set = 0;

DROP TABLE IF EXISTS t_doc_constant_keys;
CREATE TABLE t_doc_constant_keys (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_constant_keys VALUES (1);

SELECT '-- constant keys';
SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 1 + 1;
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 1 + 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY GROUPING SETS (('a'), ('b')); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_constant_keys WHERE 0 IN (SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 'a'); -- { serverError NOT_IMPLEMENTED }

SELECT '-- no keys';
SELECT count() FROM t_doc_constant_keys WHERE x = 0;
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- a constant key and a column';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 'a', x
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- a constant key in a document';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_constant_keys", "columns": ["x"], "filter": "x = 0"},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["'a'"], "aggregates": ["count() AS c"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["c"]}]}$plan$;

DROP TABLE t_doc_constant_keys;
