-- A `distinct` node of a plan document removes equal rows. On a cluster it can have two phases: the partial node
-- removes a part of the equal rows where its input is, the final node removes the rest.

DROP TABLE IF EXISTS t_doc_events;
DROP TABLE IF EXISTS t_doc_users;

CREATE TABLE t_doc_events (e_id UInt64, e_user UInt64, e_kind String) ENGINE = MergeTree ORDER BY e_id;
CREATE TABLE t_doc_users (u_id UInt64, u_name String) ENGINE = MergeTree ORDER BY u_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_events;
SYSTEM STOP MERGES t_doc_users;
INSERT INTO t_doc_events SELECT number, number % 7, 'k' || toString(number % 3) FROM numbers(10000);
INSERT INTO t_doc_users SELECT number, 'u' || toString(number) FROM numbers(5);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- one node';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "d", "op": "distinct", "input": "e"},
  {"id": "s", "op": "sort", "input": "d", "by": ["e_kind"]}]}$plan$;

SELECT '-- the document of a query with DISTINCT';
EXPLAIN plan_document = 1 SELECT DISTINCT e_kind FROM t_doc_events
SETTINGS optimize_distinct_in_order = 0, optimize_read_in_order = 0;

SELECT '-- a semi join returns the columns of both inputs';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user"], "filter": "e_id < 100"},
  {"id": "d", "op": "distinct", "input": "e"},
  {"id": "u", "op": "read", "table": "t_doc_users", "columns": ["u_id", "u_name"]},
  {"id": "j", "op": "join", "inputs": ["d", "u"], "kind": "left", "strictness": "semi", "on": "e_user = u_id"},
  {"id": "s", "op": "sort", "input": "j", "by": ["e_user"]}]}$plan$;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- two phases: each node removes a part of the equal rows, one node removes the rest';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pd", "kind": "gather"},
  {"id": "fd", "op": "distinct", "input": "g", "phase": "final"},
  {"id": "s", "op": "sort", "input": "fd", "by": ["e_user", "e_kind"], "limit": 4}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "fd", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pd", "kind": "gather"},
  {"id": "fd", "op": "distinct", "input": "g", "phase": "final"}]}$plan$;

SELECT '-- the final phase on every node: equal rows go to one node by a key';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pd", "kind": "shuffle", "keys": ["e_user"]},
  {"id": "fd", "op": "distinct", "input": "sh", "phase": "final"},
  {"id": "g", "op": "exchange", "input": "fd", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["e_user", "e_kind"], "limit": 4}]}$plan$;

EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pd", "kind": "shuffle", "keys": ["e_user"]},
  {"id": "fd", "op": "distinct", "input": "sh", "phase": "final"},
  {"id": "g", "op": "exchange", "input": "fd", "kind": "gather"}]}$plan$;

SELECT '-- phases that are not correct';
-- A partial node without a final node.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pd", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A final node without a partial node.
RUN PLAN $plan${"version": 1, "result": "fd", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "e", "kind": "gather"},
  {"id": "fd", "op": "distinct", "input": "g", "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The key of an exchange between the phases is not a column of the node.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_user", "e_kind"], "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pd", "kind": "shuffle", "keys": ["e_id"]},
  {"id": "fd", "op": "distinct", "input": "sh", "phase": "final"},
  {"id": "g", "op": "exchange", "input": "fd", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A phase in a plan for one node.
RUN PLAN $plan${"version": 1, "result": "fd", "nodes": [
  {"id": "e", "op": "read", "table": "t_doc_events", "columns": ["e_kind"]},
  {"id": "pd", "op": "distinct", "input": "e", "phase": "partial"},
  {"id": "fd", "op": "distinct", "input": "pd", "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_events;
DROP TABLE t_doc_users;
