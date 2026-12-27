-- `additional_table_filters` and `additional_result_filter` add filters to the plan of a query, and also to the plan of
-- `RUN PLAN`. A query with such a filter has no document: otherwise the filter would run two times in the same session.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS t_doc_filters;
CREATE TABLE t_doc_filters (x UInt64) ENGINE = Memory;

EXPLAIN plan_document = 1
SELECT x FROM t_doc_filters SETTINGS additional_result_filter = 'rowNumberInBlock() % 2 = 0'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x FROM t_doc_filters SETTINGS additional_table_filters = {'t_doc_filters': 'rowNumberInBlock() % 2 = 0'}; -- { serverError NOT_IMPLEMENTED }

SET additional_result_filter = 'rowNumberInBlock() % 2 = 0';
EXPLAIN plan_document = 1 SELECT x FROM t_doc_filters; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "r", "op": "read", "table": "t_doc_filters", "columns": ["x"]}]}'; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_filters;
