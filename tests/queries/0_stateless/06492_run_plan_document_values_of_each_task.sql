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

-- ------------------------------------------------------------

-- `rowNumberInAllBlocks` counts the rows that its task gets, so a step that computes it must get all rows in one task.

SET distributed_plan_default_reader_bucket_count = 4;

DROP TABLE IF EXISTS document_numbers_left;
DROP TABLE IF EXISTS document_numbers_right;
DROP TABLE IF EXISTS document_numbers_policy;
CREATE TABLE document_numbers_left (x UInt64, a UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
CREATE TABLE document_numbers_right (y UInt64, b UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 10;
CREATE TABLE document_numbers_policy (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
INSERT INTO document_numbers_left SELECT number, number % 7 FROM numbers(1000);
INSERT INTO document_numbers_right SELECT number, number % 5 FROM numbers(1000);
INSERT INTO document_numbers_policy SELECT number FROM numbers(1000);
CREATE ROW POLICY document_numbers_policy_06492 ON document_numbers_policy USING rowNumberInAllBlocks() < 5 TO ALL;

SELECT '-- a join in one task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_numbers_left", "columns": ["x", "a"]},
  {"id": "r", "op": "read", "table": "document_numbers_right", "columns": ["y", "b"]},
  {"id": "g", "op": "join", "inputs": ["l", "r"], "algorithm": "hash", "on": "x = y AND a + b + rowNumberInAllBlocks() * 100 < 100"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- a join in several tasks, both inputs split by the keys';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_numbers_left", "columns": ["x", "a"]},
  {"id": "r", "op": "read", "table": "document_numbers_right", "columns": ["y", "b"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "algorithm": "hash", "on": "x = y AND a + b + rowNumberInAllBlocks() * 100 < 100"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a join in several tasks, one input is a copy';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_numbers_left", "columns": ["x", "a"]},
  {"id": "r", "op": "read", "table": "document_numbers_right", "columns": ["y", "b"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "broadcast", "input": "r"},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "algorithm": "hash", "on": "x = y AND a + b + rowNumberInAllBlocks() * 100 < 100"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a computed key, one input is a copy';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_numbers_left", "columns": ["x", "a"]},
  {"id": "r", "op": "read", "table": "document_numbers_right", "columns": ["y", "b"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "broadcast", "input": "r"},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "algorithm": "hash", "on": "x + rowNumberInAllBlocks() * 0 = y"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a join in several tasks without such a function';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "document_numbers_left", "columns": ["x", "a"]},
  {"id": "r", "op": "read", "table": "document_numbers_right", "columns": ["y", "b"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "algorithm": "hash", "on": "x = y AND a + b < 3"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- a row policy, the read is in one task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "g", "op": "read", "table": "document_numbers_policy", "columns": ["x"], "mode": "single"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- a row policy, the read is in several tasks';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "j", "op": "read", "table": "document_numbers_policy", "columns": ["x"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP ROW POLICY document_numbers_policy_06492 ON document_numbers_policy;
DROP TABLE document_numbers_left;
DROP TABLE document_numbers_right;
DROP TABLE document_numbers_policy;

-- ------------------------------------------------------------

-- A function such as `now` has one value in a query. The server plans each node of a document on its own, and all of
-- them get the same value too. `now64(9)` has nanoseconds, so two calls at different times would have different values.

DROP TABLE IF EXISTS now_rows;
CREATE TABLE now_rows (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 100;
INSERT INTO now_rows SELECT number FROM numbers(1000);
SYSTEM STOP MERGES now_rows;

SELECT '-- two nodes and a scalar: rows, rows with another value in the second node, rows with another value in the scalar';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "one", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_now", "op": "project", "input": "one", "columns": ["now64(9) AS n"]},
  {"id": "r", "op": "read", "table": "now_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["now64(9) AS first"]},
  {"id": "q", "op": "project", "input": "p", "scalars": ["__plan_scalar_now"],
   "columns": ["first", "now64(9) AS second", "__plan_scalar_now AS third"]},
  {"id": "a", "op": "aggregate", "input": "q",
   "aggregates": ["count() AS rows", "countIf(first != second) AS other_second", "countIf(first != third) AS other_third"]}]}$plan$;

SELECT '-- the tasks of a distributed plan and the node above the gather';
SET make_distributed_plan = 1;
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "now_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "p", "op": "project", "input": "r", "columns": ["now64(9) AS first"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "q", "op": "project", "input": "g", "columns": ["first", "now64(9) AS second"]},
  {"id": "a", "op": "aggregate", "input": "q",
   "aggregates": ["count() AS rows", "uniqExact(first) AS values", "countIf(first != second) AS other_second"]}]}$plan$;

DROP TABLE now_rows;
