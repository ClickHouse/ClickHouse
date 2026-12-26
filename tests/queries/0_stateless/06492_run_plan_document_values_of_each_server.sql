-- `queryID`, and `randConstant` with a column, have one value in a server but another value in another server. When each
-- task of a document has all rows of an input, such a function would give each task other rows, and the join would mix them.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS document_values_left;
DROP TABLE IF EXISTS document_values_right;
CREATE TABLE document_values_left (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 128;
CREATE TABLE document_values_right (y UInt64) ENGINE = MergeTree ORDER BY y;
INSERT INTO document_values_left SELECT number FROM numbers(20480);
INSERT INTO document_values_right SELECT number FROM numbers(40);

SELECT '-- in the filter of a replicated read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "document_values_right", "columns": ["y"], "mode": "replicated", "filter": "cityHash64(randConstant(y), y) % 2 = 0"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "r"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- in a filter above a replicated read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "document_values_right", "columns": ["y"], "mode": "replicated"},
  {"id": "f", "op": "filter", "input": "r", "condition": "cityHash64(queryID(), y) % 2 = 0"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- in a column above a replicated read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "document_values_right", "columns": ["y"], "mode": "replicated"},
  {"id": "p", "op": "project", "input": "r", "columns": ["y", "cityHash64(queryID(), y) AS v"]},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "p"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(v) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- in a filter above a broadcast exchange';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "document_values_right", "columns": ["y"]},
  {"id": "b", "op": "exchange", "kind": "broadcast", "input": "r"},
  {"id": "f", "op": "filter", "input": "b", "condition": "cityHash64(queryID(), y) % 2 = 0"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "f"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the filter runs one time, below the broadcast exchange: each row that passes it has all rows of the left table';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "document_values_right", "columns": ["y"], "filter": "cityHash64(queryID(), y) % 2 = 0"},
  {"id": "b", "op": "exchange", "kind": "broadcast", "input": "r"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "b"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["c = u * 20480 AS has_all_rows"]}]}$plan$;

SELECT '-- the tasks share the rows, so each row has one value';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_values_left", "columns": ["x"]},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "p", "op": "project", "input": "s", "columns": ["x", "cityHash64(queryID(), x) AS v"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(x) AS u"]}]}$plan$;

DROP TABLE document_values_left;
DROP TABLE document_values_right;
