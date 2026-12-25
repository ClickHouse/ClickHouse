-- `__grouping_set` is the name of an internal column of `ROLLUP`, `CUBE` and `GROUPING SETS`, and a document leaves that
-- column out. A query whose own column has this name has no document: otherwise the document would lose the column.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS t_doc_grouping_set;
CREATE TABLE t_doc_grouping_set (x UInt64) ENGINE = Memory;

EXPLAIN plan_document = 1 SELECT x + 1 AS __grouping_set FROM t_doc_grouping_set; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x AS __grouping_set FROM t_doc_grouping_set; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x + 1 AS __grouping_set, count() FROM t_doc_grouping_set GROUP BY ROLLUP(x); -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_grouping_set;
