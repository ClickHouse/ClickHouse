-- Two nodes of a plan document that each use a set of their own. Each node must get the rows of its own set, also
-- when the plan is sent to the nodes of a cluster.

DROP TABLE IF EXISTS t_doc_two_sets;

CREATE TABLE t_doc_two_sets (x UInt64) ENGINE = MergeTree ORDER BY x;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_two_sets;
INSERT INTO t_doc_two_sets SELECT number FROM numbers(10);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- one node: `IN` the first set and `NOT IN` the second set, then the same query';
RUN PLAN $plan${"version": 1, "result": "f2", "nodes": [
  {"id": "__plan_set_s1", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x < 5"},
  {"id": "__plan_set_s2", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x != 3"},
  {"id": "r", "op": "read", "table": "t_doc_two_sets", "columns": ["x"]},
  {"id": "f1", "op": "filter", "input": "r", "condition": "x IN __plan_set_s1", "sets": ["__plan_set_s1"]},
  {"id": "f2", "op": "filter", "input": "f1", "condition": "x NOT IN __plan_set_s2", "sets": ["__plan_set_s2"]}]}$plan$;
SELECT x FROM t_doc_two_sets
WHERE x IN (SELECT x FROM t_doc_two_sets WHERE x < 5) AND x NOT IN (SELECT x FROM t_doc_two_sets WHERE x != 3);

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- a cluster: `IN` the first set and `NOT IN` the second set';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_s1", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x < 5"},
  {"id": "__plan_set_s2", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x != 3"},
  {"id": "r", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "mode": "parallel"},
  {"id": "f1", "op": "filter", "input": "r", "condition": "x IN __plan_set_s1", "sets": ["__plan_set_s1"]},
  {"id": "f2", "op": "filter", "input": "f1", "condition": "x NOT IN __plan_set_s2", "sets": ["__plan_set_s2"]},
  {"id": "g", "op": "exchange", "input": "f2", "kind": "gather"}]}$plan$;

SELECT '-- a cluster: `IN` the first set and `IN` the second set, then the same query';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_s1", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x < 5"},
  {"id": "__plan_set_s2", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x >= 4"},
  {"id": "r", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "mode": "parallel"},
  {"id": "f1", "op": "filter", "input": "r", "condition": "x IN __plan_set_s1", "sets": ["__plan_set_s1"]},
  {"id": "f2", "op": "filter", "input": "f1", "condition": "x IN __plan_set_s2", "sets": ["__plan_set_s2"]},
  {"id": "g", "op": "exchange", "input": "f2", "kind": "gather"}]}$plan$;
SELECT x FROM t_doc_two_sets
WHERE x IN (SELECT x FROM t_doc_two_sets WHERE x < 5) AND x IN (SELECT x FROM t_doc_two_sets WHERE x >= 4);

SELECT '-- a cluster: the first set is in the read node, the second set is in the filter node above it';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_s1", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x < 5"},
  {"id": "__plan_set_s2", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x != 3"},
  {"id": "r", "op": "read", "table": "t_doc_two_sets", "columns": ["x"], "filter": "x IN __plan_set_s1", "sets": ["__plan_set_s1"], "mode": "parallel"},
  {"id": "f", "op": "filter", "input": "r", "condition": "x NOT IN __plan_set_s2", "sets": ["__plan_set_s2"]},
  {"id": "g", "op": "exchange", "input": "f", "kind": "gather"}]}$plan$;

DROP TABLE t_doc_two_sets;
