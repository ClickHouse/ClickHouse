SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET max_threads = 1, max_block_size = 65505;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS t_doc_names;
CREATE TABLE t_doc_names (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_names VALUES (1, 1), (2, 2), (3, 3);

-- The document names the planner's column `__table1.x` `x`. With such an alias of the query, two columns with different
-- values would get one name, and the document would return one of the values two times.
SELECT '-- an alias like a name of the planner';
SELECT x, y + 100 AS `__table1.x` FROM t_doc_names ORDER BY x;
EXPLAIN plan_document = 1 SELECT x, y + 100 AS `__table1.x` FROM t_doc_names ORDER BY x; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, sum(y) + 100 AS `__table1.x` FROM t_doc_names GROUP BY x; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x, `__table1.x` FROM (SELECT x, y + 100 AS `__table1.x` FROM t_doc_names) ORDER BY x; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the same value with both names';
EXPLAIN plan_document = 1 SELECT x, x AS `__table1.x` FROM t_doc_names;

-- `blockSize` must see only the rows that passed the filter below it, so the document has two conditions. Without
-- `query_plan_merge_filters` the server does not run the parts of an `AND` as filters one after the other.
SELECT '-- `blockSize` after a filter';
SELECT x FROM (SELECT x FROM t_doc_names WHERE y > 1) WHERE blockSize() = 2 ORDER BY x
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_names WHERE y > 1) WHERE blockSize() = 2 ORDER BY x
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_names", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "blockSize() = 2"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;

DROP TABLE t_doc_names;
