-- The phases of a `distinct` node of a plan document are two steps that do not need each other. A partial node
-- removes a part of the equal rows in each stream of rows, so that less rows come to the node above it. A final node
-- removes all equal rows. A node without a phase is both steps.

DROP TABLE IF EXISTS t_doc_events;

CREATE TABLE t_doc_events (e_id UInt64, e_user UInt64, e_kind String) ENGINE = MergeTree ORDER BY e_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_events;
INSERT INTO t_doc_events SELECT number, number % 7, 'k' || toString(number % 3) FROM numbers(10000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a node without a phase is two steps';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "d", "op": "distinct", "input": "e"}]}$plan$;

SELECT '-- a final node is one step';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "d", "op": "distinct", "input": "e", "phase": "final"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "d", "op": "distinct", "input": "e", "phase": "final"},
  {"id": "s", "op": "sort", "input": "d", "by": ["e_kind ASC"]}]}$plan$;

SELECT '-- partial nodes below a union, one final node above it: the plan of `UNION DISTINCT`';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e1", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "filter": "e_id < 5000"},
  {"id": "p1", "op": "distinct", "input": "e1", "phase": "partial"},
  {"id": "e2", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "filter": "e_id >= 5000"},
  {"id": "p2", "op": "distinct", "input": "e2", "phase": "partial"},
  {"id": "u", "op": "union", "inputs": ["p1", "p2"]},
  {"id": "d", "op": "distinct", "input": "u", "phase": "final"},
  {"id": "s", "op": "sort", "input": "d", "by": ["e_kind ASC"]}]}$plan$;

EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "e1", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "filter": "e_id < 5000"},
  {"id": "p1", "op": "distinct", "input": "e1", "phase": "partial"},
  {"id": "e2", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "filter": "e_id >= 5000"},
  {"id": "p2", "op": "distinct", "input": "e2", "phase": "partial"},
  {"id": "u", "op": "union", "inputs": ["p1", "p2"]},
  {"id": "d", "op": "distinct", "input": "u", "phase": "final"}]}$plan$;

SELECT '-- a partial node below a sort, a final node that keeps the order above it: the plan of `SELECT DISTINCT ... ORDER BY`';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"]},
  {"id": "p", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "s", "op": "sort", "input": "p", "by": ["e_user DESC", "e_kind ASC"]},
  {"id": "d", "op": "distinct", "input": "s", "phase": "final", "keeps_order": true},
  {"id": "top", "op": "limit", "input": "d", "limit": 4}]}$plan$;
SELECT DISTINCT e_user, e_kind FROM t_doc_events ORDER BY e_user DESC, e_kind ASC LIMIT 4;

SELECT '-- the document of a query with `DISTINCT` and `ORDER BY`';
EXPLAIN plan_document = 1 SELECT DISTINCT e_user, e_kind FROM t_doc_events ORDER BY e_user DESC, e_kind ASC
SETTINGS optimize_distinct_in_order = 0, optimize_read_in_order = 0, max_threads = 2, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1;

SELECT '-- a partial node cannot keep the order';
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "p", "op": "distinct", "input": "e", "phase": "partial", "keeps_order": true},
  {"id": "d", "op": "distinct", "input": "p", "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the rows or bytes of a `DISTINCT`, the optimizer keeps the step on one node.
SET max_rows_in_distinct = 0, max_bytes_in_distinct = 0;

SELECT '-- only a final node, above a gather';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "e", "kind": "gather"},
  {"id": "d", "op": "distinct", "input": "g", "phase": "final"},
  {"id": "s", "op": "sort", "input": "d", "by": ["e_kind ASC"]}]}$plan$;

SELECT '-- a node without a phase on every node of the cluster, after a shuffle by a key';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "e", "kind": "shuffle", "keys": ["e_user"]},
  {"id": "d", "op": "distinct", "input": "sh"},
  {"id": "g", "op": "exchange", "input": "d", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["e_user ASC", "e_kind ASC"], "limit": 4}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "e", "kind": "shuffle", "keys": ["e_user"]},
  {"id": "d", "op": "distinct", "input": "sh"},
  {"id": "g", "op": "exchange", "input": "d", "kind": "gather"}]}$plan$;

DROP TABLE t_doc_events;
