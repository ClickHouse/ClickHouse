-- `NaN` values can have different bits, and `-0.` is equal to `0.`. A merge join compares the values, and an exchange
-- hashes the bits. So an exchange cannot split the rows of a merge join by a key with floating-point values.

SET allow_experimental_query_plan_document = 1;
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

-- ------------------------------------------------------------

-- Values of two types that are equal can have different hashes. The exchanges that bring the rows of a join together hash
-- the values of one type, also when another join is between an exchange and this join.

DROP TABLE IF EXISTS hash_types;
CREATE TABLE hash_types (small UInt32, big UInt64, nullable Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO hash_types SELECT number, number, if(number % 10 = 0, NULL, number) FROM numbers(1000);

SELECT '-- small, small, nullable: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, big: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.big;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["big AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, big, nullable: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.big JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["big AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- big, small, small: all are split';
SELECT count(), sum(t1.big) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.big = t2.small JOIN hash_types AS t3 ON t1.big = t3.small;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["big AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["small AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, nullable: the second one is a copy';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "broadcast", "input": "b1"},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, big: the second one is a copy';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.big;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["big AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "broadcast", "input": "b1"},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

DROP TABLE hash_types;
