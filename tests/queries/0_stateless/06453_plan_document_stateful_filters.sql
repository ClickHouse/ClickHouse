-- A stateful function, such as `rowNumberInBlock`, must see only the rows that passed the filters below it. The document of
-- such a query has a `filter` node of its own: with one condition for both filters it would return other rows.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET max_threads = 1, max_block_size = 65505;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_filter_push_down = 1, query_plan_merge_filters = 1;

-- The rows that the filters return depend on the order of the rows in the table.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_doc_stateful;
CREATE TABLE t_doc_stateful (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_stateful SELECT number, number FROM numbers(1, 6);

SELECT '-- the second filter is stateful';
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE y > 1) WHERE rowNumberInBlock() % 2 = 0 ORDER BY x
SETTINGS optimize_move_to_prewhere = 0;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE y > 1) WHERE rowNumberInBlock() % 2 = 0 ORDER BY x
SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- the first filter is stateful';
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE rowNumberInAllBlocks() % 2 = 0) WHERE rowNumberInAllBlocks() % 2 = 0 ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE rowNumberInAllBlocks() % 2 = 0) WHERE rowNumberInAllBlocks() % 2 = 0 ORDER BY x;

SELECT '-- `PREWHERE` and a stateful `WHERE`';
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE rowNumberInBlock() % 2 = 0 ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE rowNumberInBlock() % 2 = 0 ORDER BY x;

SELECT '-- a document with the two filters';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_stateful", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "rowNumberInBlock() % 2 = 0"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$;
EXPLAIN plan_document = 1
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_stateful", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "rowNumberInBlock() % 2 = 0"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$;

SELECT '-- filters without a stateful function are one condition';
EXPLAIN plan_document = 1
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE x < 5 ORDER BY x;

DROP TABLE t_doc_stateful;
