-- A `read` node of a plan document with `"final": true` reads the table as `FROM table FINAL` does.

DROP TABLE IF EXISTS t_doc_versions;

CREATE TABLE t_doc_versions (v_key UInt64, v_value UInt64, v_version UInt64)
ENGINE = ReplacingMergeTree(v_version) ORDER BY v_key
-- With small granules the nodes of a cluster get different ranges of the keys.
SETTINGS index_granularity = 4;
-- Without merges the table keeps both versions of a key, so `FINAL` has rows to choose from.
SYSTEM STOP MERGES t_doc_versions;
INSERT INTO t_doc_versions SELECT number, number, 1 FROM numbers(100);
INSERT INTO t_doc_versions SELECT number, number + 1000, 2 FROM numbers(50);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- without `final` the node returns all versions';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

SELECT '-- with `final` it returns the last version of each key, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "final": true},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;
SELECT count() AS rows, sum(v_value) AS total FROM t_doc_versions FINAL;

SELECT '-- the condition of the node is for the rows that `FINAL` returns, then the same query';
-- The first versions of the keys 48 and 49 pass the condition, but `FINAL` does not return them.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "filter": "v_value BETWEEN 48 AND 52", "final": true},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_key ASC"]}]}$plan$;
SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_value BETWEEN 48 AND 52 ORDER BY v_key;

SELECT '-- the document of a query with `FINAL`';
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_value BETWEEN 48 AND 52
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 0;

SELECT '-- a condition on the sorting key that the server moved to `PREWHERE`';
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_key < 3
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1;

SELECT '-- `PREWHERE` on another column drops rows before `FINAL`, which a document cannot say';
SELECT v_key, v_value FROM t_doc_versions FINAL PREWHERE v_value < 2 ORDER BY v_key;
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL PREWHERE v_value < 2; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a table that has no `FINAL`';
DROP TABLE IF EXISTS t_doc_plain;
CREATE TABLE t_doc_plain (p_key UInt64) ENGINE = Log;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_plain", "columns": ["p_key"], "final": true}]}$plan$; -- { serverError ILLEGAL_FINAL }
DROP TABLE t_doc_plain;

SELECT '-- the field must be `true` or `false`';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key"], "final": 1}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a read with `FINAL` by all nodes of a cluster: the versions of one key go to one node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "mode": "parallel", "final": true},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

SELECT '-- the document of that plan keeps the field';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "mode": "parallel", "final": true},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

DROP TABLE t_doc_versions;
