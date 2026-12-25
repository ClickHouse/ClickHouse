-- With `prefer_column_name_to_alias`, two columns of a query can have one name and different values. A document finds a
-- column by its name, so such a query has no document: otherwise the document would return one of the values two times.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET prefer_column_name_to_alias = 1;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS t_doc_one_name;
CREATE TABLE t_doc_one_name (x UInt64, y UInt64) ENGINE = Memory;
INSERT INTO t_doc_one_name VALUES (1, 10);

SELECT '-- different values';
SELECT x, y AS x FROM t_doc_one_name;
EXPLAIN plan_document = 1 SELECT x, y AS x FROM t_doc_one_name; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, x + y AS x FROM t_doc_one_name; -- { serverError NOT_IMPLEMENTED }

SELECT '-- one value two times';
SELECT x, x, x + y AS s, x + y AS s FROM t_doc_one_name;
EXPLAIN plan_document = 1 SELECT x, x, x + y AS s, x + y AS s FROM t_doc_one_name;

DROP TABLE t_doc_one_name;
