-- A query with a call of `indexHint` has no plan document. The read returns only the rows of the ranges that the hint
-- keeps, and the plan does not have the condition of the hint as an expression, so a document made from the plan
-- would return other rows.

DROP TABLE IF EXISTS t_doc_hint;

CREATE TABLE t_doc_hint (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0;
INSERT INTO t_doc_hint SELECT number, number % 10 FROM numbers(1000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the hint keeps the first 100 rows of the table';
SELECT count() FROM t_doc_hint WHERE indexHint(a < 10) AND b = 3;

SELECT '-- the query has no document';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_hint WHERE indexHint(a < 10) AND b = 3; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a document can have the hint in the text of a filter';
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_hint", "columns": ["b"], "filter": "indexHint(a < 10) AND (b = 3)"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows_of_result"]}]}$plan$;

DROP TABLE t_doc_hint;
