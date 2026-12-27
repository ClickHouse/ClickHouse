-- An input of a join that is in one task runs in each task of the other input. This is correct only when it gives the
-- same rows each time. Another input needs a `broadcast` exchange, which makes the rows one time.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS copies_left;
DROP TABLE IF EXISTS copies_right;
CREATE TABLE copies_left (x UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE copies_right (y UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO copies_left SELECT number FROM numbers(1000);
INSERT INTO copies_right SELECT number FROM numbers(4);

SELECT '-- the query in SQL';
SELECT count(), uniqExact(z) FROM copies_left CROSS JOIN (SELECT rand64() AS z FROM copies_right);

SELECT '-- random values, made one time';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["rand64() AS z"]},
  {"id": "b", "op": "exchange", "kind": "broadcast", "input": "p"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "b"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$;

SELECT '-- random values, made in each task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["rand64() AS z"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "p"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- random values, below a filter';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["rand64() AS z"]},
  {"id": "f", "op": "filter", "input": "p", "condition": "z != 0"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- random values, in the filter of the read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"], "filter": "(y + rand()) % 2 = 0"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "r"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a limit takes some rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["y AS z"]},
  {"id": "f", "op": "limit", "input": "p", "limit": 2},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a value that depends on the order of the rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "f", "op": "aggregate", "input": "r", "aggregates": ["any(y) AS z"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the rows of a gather are in one task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "columns": ["y"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["y"]},
  {"id": "gr", "op": "exchange", "kind": "gather", "input": "sr"},
  {"id": "p", "op": "project", "input": "gr", "columns": ["y AS z"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "p"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a read that is not replicated: each task can see other parts of the table';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "columns": ["y"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "r"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a read with a filter and an expression gives the same rows in each task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["y * 2 AS z"]},
  {"id": "f", "op": "filter", "input": "p", "condition": "z > 0"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$;

SELECT '-- also a join of two such reads';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "r2", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r2", "columns": ["y AS z"]},
  {"id": "i", "op": "join", "inputs": ["r", "p"], "on": "y = z"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "i"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$;

SELECT '-- an `any` join takes one of the rows that match';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "r2", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r2", "columns": ["y AS z"]},
  {"id": "i", "op": "join", "kind": "left", "strictness": "any", "inputs": ["r", "p"], "on": "y = z"},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "i"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a `semi` join, when the result uses its other input, and when it does not';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "r2", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r2", "columns": ["y AS y2"]},
  {"id": "i", "op": "join", "kind": "left", "strictness": "semi", "inputs": ["r", "p"], "on": "y = y2"},
  {"id": "e", "op": "project", "input": "i", "columns": ["y2 + 1 AS z"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "e"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "copies_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "r", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "r2", "op": "read", "table": "copies_right", "mode": "replicated", "columns": ["y"]},
  {"id": "p", "op": "project", "input": "r2", "columns": ["y AS y2"]},
  {"id": "i", "op": "join", "kind": "left", "strictness": "semi", "inputs": ["r", "p"], "on": "y = y2", "columns": ["y"]},
  {"id": "e", "op": "project", "input": "i", "columns": ["y + 1 AS z"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["sl", "e"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$;

DROP TABLE copies_left;
DROP TABLE copies_right;
