-- `rowNumberInAllBlocks` counts the rows that its task gets, so a step that computes it must get all rows in one task.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_default_reader_bucket_count = 4;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS document_numbers_left;
DROP TABLE IF EXISTS document_numbers_right;
DROP TABLE IF EXISTS document_numbers_policy;
CREATE TABLE document_numbers_left (x UInt64, a UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
CREATE TABLE document_numbers_right (y UInt64, b UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 10;
CREATE TABLE document_numbers_policy (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
INSERT INTO document_numbers_left SELECT number, number % 7 FROM numbers(1000);
INSERT INTO document_numbers_right SELECT number, number % 5 FROM numbers(1000);
INSERT INTO document_numbers_policy SELECT number FROM numbers(1000);
CREATE ROW POLICY document_numbers_policy_06498 ON document_numbers_policy USING rowNumberInAllBlocks() < 5 TO ALL;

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

DROP ROW POLICY document_numbers_policy_06498 ON document_numbers_policy;
DROP TABLE document_numbers_left;
DROP TABLE document_numbers_right;
DROP TABLE document_numbers_policy;
