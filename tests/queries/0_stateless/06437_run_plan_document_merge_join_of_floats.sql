-- `NaN` values can have different bits, and `-0.` is equal to `0.`. A merge join compares the values, and an exchange
-- hashes the bits. So an exchange cannot split the rows of a merge join by a key with floating-point values.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS nan_left;
DROP TABLE IF EXISTS nan_right;
CREATE TABLE nan_left (x Float64, i UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 4;
CREATE TABLE nan_right (y Float64, k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 4;
INSERT INTO nan_left SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)), number FROM numbers(16);
INSERT INTO nan_right SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)), number FROM numbers(16);

SELECT '-- the queries in SQL: a merge join and a hash join';
SELECT count() FROM nan_left INNER ALL JOIN nan_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge';
SELECT count() FROM nan_left INNER ALL JOIN nan_right ON x = y SETTINGS join_algorithm = 'hash';

SELECT '-- a merge join in one task';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["x"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "gl", "op": "exchange", "kind": "gather", "input": "sl"},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["gl", "r"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- `full_sorting_merge` above `scatter`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["x", "i"]},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["y"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `full_sorting_merge` above `shuffle`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["x", "i"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["y"], "mode": "parallel"},
  {"id": "sl", "op": "exchange", "kind": "shuffle", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "shuffle", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `partial_merge` above `scatter`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["x", "i"]},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["y"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "on": "x = y", "algorithm": "partial_merge"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `hash` above `shuffle`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["x", "i"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["y"], "mode": "parallel"},
  {"id": "sl", "op": "exchange", "kind": "shuffle", "input": "l", "keys": ["x"]},
  {"id": "sr", "op": "exchange", "kind": "shuffle", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "on": "x = y", "algorithm": "hash"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- `full_sorting_merge` with an integer key';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "nan_left", "columns": ["i"]},
  {"id": "r", "op": "read", "table": "nan_right", "columns": ["k"]},
  {"id": "sl", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["i"]},
  {"id": "sr", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["k"]},
  {"id": "j", "op": "join", "inputs": ["sl", "sr"], "on": "i = k", "algorithm": "full_sorting_merge"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c"]}]}$plan$;

DROP TABLE nan_left;
DROP TABLE nan_right;
