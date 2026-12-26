-- A node of a plan document that is an input of more than one node makes its rows one time. One use saves the rows,
-- and each other use reads the saved rows. A use that reads them must not get a part of the rows, so the node must be
-- the right input of the join above both uses, with only `project` nodes between them.

DROP TABLE IF EXISTS t_doc_shared;
DROP TABLE IF EXISTS t_doc_shared_empty;

CREATE TABLE t_doc_shared (n UInt64, x UInt8) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_doc_shared_empty (y UInt8) ENGINE = MergeTree ORDER BY y;
INSERT INTO t_doc_shared SELECT number, 1 FROM numbers(1000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a limit above the use that reads the saved rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "lim", "op": "limit", "input": "r", "limit": 1},
  {"id": "l", "op": "project", "input": "lim", "columns": ["n AS ln", "x AS lx"]},
  {"id": "r2", "op": "project", "input": "r", "columns": ["n AS rn", "x AS rx"]},
  {"id": "j", "op": "join", "inputs": ["l", "r2"], "kind": "inner", "on": "lx = rx"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- a limit above the use that saves the rows: the other use would read the rows that came before the limit';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "l", "op": "project", "input": "r", "columns": ["n AS ln", "x AS lx"]},
  {"id": "lim", "op": "limit", "input": "r", "limit": 1},
  {"id": "r2", "op": "project", "input": "lim", "columns": ["n AS rn", "x AS rx"]},
  {"id": "j", "op": "join", "inputs": ["l", "r2"], "kind": "inner", "on": "lx = rx"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a join with an empty right input does not read its left input, which saves the rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "e", "op": "read", "table": "t_doc_shared_empty", "columns": ["y"]},
  {"id": "l", "op": "project", "input": "r", "columns": ["n AS ln", "x AS lx"]},
  {"id": "j2", "op": "join", "inputs": ["r", "e"], "kind": "inner", "on": "x = y"},
  {"id": "j", "op": "join", "inputs": ["l", "j2"], "kind": "left", "on": "lx = x"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_shared;
DROP TABLE t_doc_shared_empty;
